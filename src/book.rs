// src/book.rs
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub type OrderId = u64;
pub type ClientId = u64;
pub type InstrumentId = u32;
pub type Price = i64;
pub type Qty = i64;
pub type Ts = i128;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum Side {
    Buy = 0,
    Sell = 1,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum OrderType {
    Limit = 0,
    Market = 1,
    IOC = 2,
    FOK = 3,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Order {
    pub id: OrderId,
    pub client: ClientId,
    pub instr: InstrumentId,
    pub side: Side,
    pub typ: OrderType,
    pub price: Price,
    pub qty: Qty,
    pub ts: Ts,

    // Intrusive list pointers (indices into slab)
    #[serde(skip)]
    pub prev: Option<usize>,
    #[serde(skip)]
    pub next: Option<usize>,
}

impl Order {
    #[allow(dead_code)]
    pub fn remaining(&self) -> Qty {
        self.qty
    }
    pub fn is_buy(&self) -> bool {
        self.side == Side::Buy
    }
    #[allow(dead_code)]
    pub fn is_sell(&self) -> bool {
        self.side == Side::Sell
    }
}

// Price level: head/tail indices into the slab
#[derive(Debug, Clone)]
pub struct PriceLevel {
    pub head: Option<usize>,
    pub tail: Option<usize>,
    pub total_qty: Qty,
    #[allow(dead_code)]
    pub price: Price,
}

impl PriceLevel {
    pub fn new(price: Price) -> Self {
        PriceLevel {
            head: None,
            tail: None,
            total_qty: 0,
            price,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.head.is_none()
    }
}

#[derive(Debug)]
pub struct OrderBook {
    // slab for orders
    pub slab: Vec<Option<Order>>, // indexes are stable
    pub free_list: Vec<usize>,

    // price ladder mapping: price -> level
    pub bids: HashMap<Price, PriceLevel>,
    pub asks: HashMap<Price, PriceLevel>,

    // sorted price index for best retrieval
    pub bid_prices: Vec<Price>, // descending
    pub ask_prices: Vec<Price>, // ascending

    // order index: order id -> slab index
    pub order_index: HashMap<OrderId, usize>,
}

impl OrderBook {
    pub fn new() -> Self {
        OrderBook {
            slab: Vec::with_capacity(1_000_000),
            free_list: Vec::with_capacity(1024),
            bids: HashMap::new(),
            asks: HashMap::new(),
            bid_prices: Vec::new(),
            ask_prices: Vec::new(),
            order_index: HashMap::new(),
        }
    }

    pub fn allocate_slot(&mut self, o: Order) -> usize {
        if let Some(idx) = self.free_list.pop() {
            self.slab[idx] = Some(o);
            idx
        } else {
            self.slab.push(Some(o));
            self.slab.len() - 1
        }
    }

    fn deallocate_slot(&mut self, idx: usize) {
        self.slab[idx] = None;
        self.free_list.push(idx);
    }

    fn insert_price_level_if_missing(&mut self, price: Price, side_buy: bool) {
        if side_buy {
            if !self.bids.contains_key(&price) {
                self.bids.insert(price, PriceLevel::new(price));
                // insert into bid_prices keeping descending order
                match self
                    .bid_prices
                    .binary_search_by(|p| p.cmp(&price).reverse())
                {
                    Ok(_) => {}
                    Err(pos) => self.bid_prices.insert(pos, price),
                }
            }
        } else {
            if !self.asks.contains_key(&price) {
                self.asks.insert(price, PriceLevel::new(price));
                match self.ask_prices.binary_search(&price) {
                    Ok(_) => {}
                    Err(pos) => self.ask_prices.insert(pos, price),
                }
            }
        }
    }

    pub fn add_order(&mut self, o: Order) -> usize {
        let side_buy = o.is_buy();
        let price = o.price;
        self.insert_price_level_if_missing(price, side_buy);
        let idx = self.allocate_slot(o);
        let level = if side_buy {
            self.bids.get_mut(&price).unwrap()
        } else {
            self.asks.get_mut(&price).unwrap()
        };
        // append to tail
        if level.tail.is_none() {
            level.head = Some(idx);
            level.tail = Some(idx);
        } else {
            let tail_idx = level.tail.unwrap();
            if let Some(ref mut tail_ord) = self.slab[tail_idx] {
                tail_ord.next = Some(idx);
            }
            if let Some(ref mut added) = self.slab[idx] {
                added.prev = Some(level.tail.unwrap());
            }
            level.tail = Some(idx);
        }
        level.total_qty += self.slab[idx].as_ref().unwrap().qty;
        let id = self.slab[idx].as_ref().unwrap().id;
        self.order_index.insert(id, idx);
        idx
    }

    // pop front (head) of price level and return slab index
    pub fn pop_front_of_level(&mut self, price: Price, side_buy: bool) -> Option<usize> {
        let levels = if side_buy {
            &mut self.bids
        } else {
            &mut self.asks
        };
        if let Some(lvl) = levels.get_mut(&price) {
            if let Some(head_idx) = lvl.head {
                // detach head
                let next_idx = self.slab[head_idx].as_ref().unwrap().next;
                lvl.head = next_idx;
                if let Some(nidx) = next_idx {
                    if let Some(ref mut n) = self.slab[nidx] {
                        n.prev = None;
                    }
                } else {
                    lvl.tail = None;
                }
                lvl.total_qty -= self.slab[head_idx].as_ref().unwrap().qty;
                let id = self.slab[head_idx].as_ref().unwrap().id;
                self.order_index.remove(&id);
                // remove pointers from node
                if let Some(ref mut node) = self.slab[head_idx] {
                    node.prev = None;
                    node.next = None;
                }
                return Some(head_idx);
            }
        }
        None
    }

    pub fn remove_order_by_id(&mut self, oid: OrderId) -> Option<usize> {
        let idx = self.order_index.remove(&oid)?;
        if let Some(ord) = self.slab[idx].take() {
            // detach from level linked list
            let price = ord.price;
            let side_buy = ord.is_buy();
            let levels = if side_buy {
                &mut self.bids
            } else {
                &mut self.asks
            };
            if let Some(lvl) = levels.get_mut(&price) {
                match (ord.prev, ord.next) {
                    (None, None) => {
                        // only node
                        lvl.head = None;
                        lvl.tail = None;
                    }
                    (None, Some(n)) => {
                        // head
                        lvl.head = Some(n);
                        if let Some(ref mut nnode) = self.slab[n] {
                            nnode.prev = None;
                        }
                    }
                    (Some(p), None) => {
                        // tail
                        lvl.tail = Some(p);
                        if let Some(ref mut pnode) = self.slab[p] {
                            pnode.next = None;
                        }
                    }
                    (Some(p), Some(n)) => {
                        if let Some(ref mut pnode) = self.slab[p] {
                            pnode.next = Some(n);
                        }
                        if let Some(ref mut nnode) = self.slab[n] {
                            nnode.prev = Some(p);
                        }
                    }
                }
                lvl.total_qty -= ord.qty;
            }
            // slot freed
            self.deallocate_slot(idx);
            return Some(idx);
        }
        None
    }

    // get best bid price (highest) and best ask price (lowest)
    pub fn best_bid(&self) -> Option<Price> {
        self.bid_prices.first().copied()
    }
    pub fn best_ask(&self) -> Option<Price> {
        self.ask_prices.first().copied()
    }

    // cleanup empty price levels (call after pops)
    pub fn cleanup_price_level_if_empty(&mut self, price: Price, side_buy: bool) {
        let levels = if side_buy {
            &mut self.bids
        } else {
            &mut self.asks
        };
        let price_vec = if side_buy {
            &mut self.bid_prices
        } else {
            &mut self.ask_prices
        };
        if let Some(lvl) = levels.get(&price) {
            if lvl.is_empty() {
                levels.remove(&price);
                if let Ok(pos) = price_vec.binary_search(&price) {
                    price_vec.remove(pos);
                } else {
                    // for bids we did binary_search_by(reverse), but removal is fine by linear search fallback
                    if let Some(p) = price_vec.iter().position(|p| *p == price) {
                        price_vec.remove(p);
                    }
                }
            }
        }
    }
}
