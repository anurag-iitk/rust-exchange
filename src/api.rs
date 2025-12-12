// src/api.rs
use crate::engine::{EngineMsg, Trade};
use crate::book::{Order, Side, OrderType};
use tokio::sync::mpsc::Sender;
use warp::Filter;
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use tokio::sync::broadcast::Receiver;
use std::sync::Arc;
use parking_lot::Mutex;

#[derive(Deserialize)]
pub struct SubmitOrderReq {
    pub id: Option<u64>,
    pub client: u64,
    pub instr: u32,
    pub side: u8, // 0 buy 1 sell
    pub typ: u8, // 0 limit 1 market
    pub price: i64,
    pub qty: i64,
}

#[derive(Serialize)]
pub struct SubmitResp { pub status: &'static str, pub id: u64 }

pub fn start_api(tx: Sender<EngineMsg>, trade_sub: Receiver<Trade>) {
    // POST /order
    let tx_clone = tx.clone();
    let order_route = warp::path("order")
        .and(warp::post())
        .and(warp::body::json())
        .and_then(move |req: SubmitOrderReq| {
            let tx = tx_clone.clone();
            async move {
                let id = req.id.unwrap_or_else(|| chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0) as u64);
                let side = if req.side == 0 { Side::Buy } else { Side::Sell };
                let typ = if req.typ == 0 { OrderType::Limit } else { OrderType::Market };
                let order = Order {
                    id,
                    client: req.client,
                    instr: req.instr,
                    side,
                    typ,
                    price: req.price,
                    qty: req.qty,
                    ts: 0,
                    prev: None,
                    next: None,
                };
                if let Err(e) = tx.send(EngineMsg::NewOrder(order)).await {
                    tracing::error!("engine channel closed: {:?}", e);
                    return Err(warp::reject::not_found());
                }
                let resp = SubmitResp { status: "ok", id };
                Ok::<_, warp::Rejection>(warp::reply::json(&resp))
            }
        });

    // POST /cancel
    let tx_clone = tx.clone();
    let cancel_route = warp::path("cancel")
        .and(warp::post())
        .and(warp::body::json())
        .and_then(move |p: serde_json::Value| {
            let tx = tx_clone.clone();
            async move {
                if let Some(idv) = p.get("id").and_then(|v| v.as_u64()) {
                    if let Err(e) = tx.send(EngineMsg::Cancel(idv)).await {
                        tracing::error!("engine channel closed: {:?}", e);
                        return Err(warp::reject::not_found());
                    }
                    return Ok::<_, warp::Rejection>(warp::reply::json(&serde_json::json!({"status":"ok"})));
                }
                Err(warp::reject::not_found())
            }
        });

    // GET /md -> stream last trade non-blocking (simple)
    let trade_sub_arc = Arc::new(Mutex::new(trade_sub));
    let trade_sub_clone = trade_sub_arc.clone();
    let md_route = warp::path("md")
        .and(warp::get())
        .and(warp::any().map(move || trade_sub_clone.clone()))
        .and_then(|sub_arc: Arc<Mutex<Receiver<Trade>>>| async move {
            let mut sub = sub_arc.lock().resubscribe();
            // wait up to small timeout for a trade
            match tokio::time::timeout(std::time::Duration::from_millis(10), sub.recv()).await {
                Ok(Ok(trade)) => Ok::<_, Infallible>(warp::reply::json(&trade)),
                _ => Ok(warp::reply::json(&serde_json::json!({"status":"no-data"}))),
            }
        });

    let routes = order_route.or(cancel_route).or(md_route);
    tokio::spawn(async move {
        warp::serve(routes).run(([0,0,0,0], 8080)).await;
    });
}
