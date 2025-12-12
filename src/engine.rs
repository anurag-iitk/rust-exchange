// src/engine.rs
use crate::book::*;
use crate::wal::WAL;
use std::sync::Arc;
use tokio::sync::{mpsc, broadcast};
use anyhow::Result;
use std::time::{SystemTime, UNIX_EPOCH};
use serde::{Serialize, Deserialize};

#[derive(Debug, Clone)]
pub enum EngineMsg {
    NewOrder(Order),
    Cancel(OrderId),
    #[allow(dead_code)]
    SnapshotRequest,
    Shutdown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Trade {
    pub buy_id: OrderId,
    pub sell_id: OrderId,
    pub price: Price,
    pub qty: Qty,
    pub ts: Ts,
}

pub struct Engine {
    book: OrderBook,
    rx: mpsc::Receiver<EngineMsg>,
    wal: Arc<WAL>,
    pub trade_tx: broadcast::Sender<Trade>,
}

impl Engine {
    pub fn new(rx: mpsc::Receiver<EngineMsg>, wal: Arc<WAL>) -> Self {
        let (tx, _rx) = broadcast::channel(1024);
        Engine { book: OrderBook::new(), rx, wal, trade_tx: tx }
    }

    fn timestamp() -> Ts {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        now.as_nanos() as Ts
    }

    pub async fn run(mut self) -> Result<()> {
        tracing::info!("Engine starting main loop");
        while let Some(msg) = self.rx.recv().await {
            match msg {
                EngineMsg::NewOrder(mut o) => {
                    o.ts = Self::timestamp();
                    // append to WAL queue (async safe, doesn't fsync)
                    self.wal.append_order(o.clone())?;
                    // apply synchronously to in-memory book
                    self.apply_order(o).await?;
                }
                EngineMsg::Cancel(id) => {
                    self.wal.append_cancel(id)?;
                    self.apply_cancel(id).await?;
                }
                EngineMsg::SnapshotRequest => {
                    // produce snapshot marker and (optionally) write snapshot state to disk
                    let seq = 0u64; // placeholder seq number
                    self.wal.append_snapshot_marker(seq)?;
                    // snapshot logic omitted for brevity
                }
                EngineMsg::Shutdown => {
                    tracing::info!("Engine received shutdown");
                    break;
                }
            }
        }
        Ok(())
    }

    async fn apply_order(&mut self, mut o: Order) -> Result<()> {
        // matching hot-path
        if o.typ == OrderType::Market {
            // market buy vs best ask; market sell vs best bid
            if o.is_buy() {
                while o.qty > 0 {
                    let best_ask = self.book.best_ask();
                    if best_ask.is_none() { break; }
                    let p = best_ask.unwrap();
                    // take head of price level
                    if let Some(idx) = self.book.pop_front_of_level(p, false) {
                        let mut resting = self.book.slab[idx].take().unwrap(); // we popped it
                        let traded = std::cmp::min(o.qty, resting.qty);
                        let trade = Trade {
                            buy_id: o.id,
                            sell_id: resting.id,
                            price: resting.price,
                            qty: traded,
                            ts: Self::timestamp(),
                        };
                        o.qty -= traded;
                        resting.qty -= traded;
                        // if resting still has qty, reinsert as head (we popped it)
                        if resting.qty > 0 {
                            // reinsert at front (for simplicity, append to head)
                            // simpler: change to push_front; but we keep simple by adding back
                            let resting_id = resting.id;
                            let node = resting;
                            let idx2 = self.book.allocate_slot(node);
                            // linking at head omitted - production code would implement push_front
                            // for now just append -> lower priority, acceptable for prototype
                            // in production, we must preserve time priority
                            if let Some(ref mut lvl) = self.book.asks.get_mut(&p) {
                                // append at tail
                                if lvl.tail.is_none() { lvl.head = Some(idx2); lvl.tail = Some(idx2); }
                                else {
                                    let tail = lvl.tail.unwrap();
                                    if let Some(ref mut tnode) = self.book.slab[tail] { tnode.next = Some(idx2); }
                                    if let Some(ref mut anode) = self.book.slab[idx2] { anode.prev = Some(tail); }
                                    lvl.tail = Some(idx2);
                                }
                                lvl.total_qty += traded;
                                self.book.order_index.insert(resting_id, idx2);
                            }
                        }
                        // send trade
                        let _ = self.trade_tx.send(trade);
                        // cleanup price level if empty
                        self.book.cleanup_price_level_if_empty(p, false);
                    } else {
                        break;
                    }
                }
                if o.qty > 0 {
                    // leftover market is cancelled or returned (for prototype we drop leftover)
                }
            } else {
                // sell market symmetric
                while o.qty > 0 {
                    let best_bid = self.book.best_bid();
                    if best_bid.is_none() { break; }
                    let p = best_bid.unwrap();
                    if let Some(idx) = self.book.pop_front_of_level(p, true) {
                        let mut resting = self.book.slab[idx].take().unwrap();
                        let traded = std::cmp::min(o.qty, resting.qty);
                        let trade = Trade {
                            buy_id: resting.id,
                            sell_id: o.id,
                            price: resting.price,
                            qty: traded,
                            ts: Self::timestamp(),
                        };
                        o.qty -= traded;
                        resting.qty -= traded;
                        if resting.qty > 0 {
                            // reinsert simplified as above
                            let resting_id = resting.id;
                            let idx2 = self.book.allocate_slot(resting);
                            if let Some(lvl) = self.book.bids.get_mut(&p) {
                                if lvl.tail.is_none() { lvl.head = Some(idx2); lvl.tail = Some(idx2); }
                                else {
                                    let tail = lvl.tail.unwrap();
                                    if let Some(ref mut tnode) = self.book.slab[tail] { tnode.next = Some(idx2); }
                                    if let Some(ref mut anode) = self.book.slab[idx2] { anode.prev = Some(tail); }
                                    lvl.tail = Some(idx2);
                                }
                                lvl.total_qty += traded;
                            }
                            // restore index
                            self.book.order_index.insert(resting_id, idx2);
                        }
                        let _ = self.trade_tx.send(trade);
                        self.book.cleanup_price_level_if_empty(p, true);
                    } else {
                        break;
                    }
                }
            }
        } else {
            // Limit order: match against opposite side while price crossing
            if o.is_buy() {
                while o.qty > 0 {
                    let best_ask_opt = self.book.best_ask();
                    if best_ask_opt.is_none() { break; }
                    let best_price = best_ask_opt.unwrap();
                    if best_price > o.price { break; }
                    // pop a resting order
                    if let Some(idx) = self.book.pop_front_of_level(best_price, false) {
                        let mut resting = self.book.slab[idx].take().unwrap();
                        let traded = std::cmp::min(o.qty, resting.qty);
                        let trade = Trade {
                            buy_id: o.id,
                            sell_id: resting.id,
                            price: resting.price,
                            qty: traded,
                            ts: Self::timestamp(),
                        };
                        o.qty -= traded;
                        resting.qty -= traded;
                        if resting.qty > 0 {
                            // reinsert remaining - as above simplified
                            let resting_id = resting.id;
                            let resting_qty = resting.qty;
                            let idx2 = self.book.allocate_slot(resting);
                            if let Some(lvl) = self.book.asks.get_mut(&best_price) {
                                if lvl.tail.is_none() { lvl.head = Some(idx2); lvl.tail = Some(idx2); }
                                else {
                                    let tail = lvl.tail.unwrap();
                                    if let Some(ref mut tnode) = self.book.slab[tail] { tnode.next = Some(idx2); }
                                    if let Some(ref mut anode) = self.book.slab[idx2] { anode.prev = Some(tail); }
                                    lvl.tail = Some(idx2);
                                }
                                lvl.total_qty += resting_qty;
                            }
                            self.book.order_index.insert(resting_id, idx2);
                        }
                        let _ = self.trade_tx.send(trade);
                        self.book.cleanup_price_level_if_empty(best_price, false);
                    } else { break; }
                }
                if o.qty > 0 {
                    // insert leftover into book
                    self.book.add_order(o);
                }
            } else {
                // sell limit symmetric
                while o.qty > 0 {
                    let best_bid_opt = self.book.best_bid();
                    if best_bid_opt.is_none() { break; }
                    let best_price = best_bid_opt.unwrap();
                    if best_price < o.price { break; }
                    if let Some(idx) = self.book.pop_front_of_level(best_price, true) {
                        let mut resting = self.book.slab[idx].take().unwrap();
                        let traded = std::cmp::min(o.qty, resting.qty);
                        let trade = Trade {
                            buy_id: resting.id,
                            sell_id: o.id,
                            price: resting.price,
                            qty: traded,
                            ts: Self::timestamp(),
                        };
                        o.qty -= traded;
                        resting.qty -= traded;
                        if resting.qty > 0 {
                            let resting_id = resting.id;
                            let resting_qty = resting.qty;
                            let idx2 = self.book.allocate_slot(resting);
                            if let Some(lvl) = self.book.bids.get_mut(&best_price) {
                                if lvl.tail.is_none() { lvl.head = Some(idx2); lvl.tail = Some(idx2); }
                                else {
                                    let tail = lvl.tail.unwrap();
                                    if let Some(ref mut tnode) = self.book.slab[tail] { tnode.next = Some(idx2); }
                                    if let Some(ref mut anode) = self.book.slab[idx2] { anode.prev = Some(tail); }
                                    lvl.tail = Some(idx2);
                                }
                                lvl.total_qty += resting_qty;
                            }
                            self.book.order_index.insert(resting_id, idx2);
                        }
                        let _ = self.trade_tx.send(trade);
                        self.book.cleanup_price_level_if_empty(best_price, true);
                    } else { break; }
                }
                if o.qty > 0 {
                    self.book.add_order(o);
                }
            }
        }
        Ok(())
    }

    async fn apply_cancel(&mut self, id: OrderId) -> Result<()> {
        if let Some(_idx) = self.book.remove_order_by_id(id) {
            // cancelled
        }
        Ok(())
    }
}
