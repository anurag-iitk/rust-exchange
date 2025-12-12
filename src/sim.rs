// src/sim.rs
use serde_json::json;
use reqwest::Client;
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() {
    let c = Client::new();
    for i in 0..200 {
        let side = if i % 2 == 0 { 0 } else { 1 };
        let req = json!({
            "client": 123,
            "instr": 1,
            "side": side,
            "typ": 0,
            "price": 100 + (i%5) as i64,
            "qty": 10 + (i%3) as i64
        });
        let r = c.post("http://127.0.0.1:8080/order").json(&req).send().await;
        match r {
            Ok(resp) => {
                let txt = resp.text().await.unwrap_or_default();
                println!(" => {}", txt);
            }
            Err(e) => {
                println!("err sending order: {:?}", e);
            }
        }
        sleep(Duration::from_millis(5)).await;
    }
}
