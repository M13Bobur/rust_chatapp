use axum::{
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    routing::get,
    Router,
};
use futures::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;

#[tokio::main]
async fn main() {
    let (tx, _) = broadcast::channel::<String>(100);

    let app = Router::new().route(
        "/ws",
        get({
            let tx = tx.clone();
            move |ws: WebSocketUpgrade| async move {
                ws.on_upgrade(|socket| handle_socket(socket, tx))
            }
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:8080")
        .await
        .expect("bind failed");

    println!("WebSocket server running on ws://127.0.0.1:8080/ws");

    axum::serve(listener, app).await.unwrap();
}

async fn handle_socket(socket: WebSocket, tx: broadcast::Sender<String>) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = tx.subscribe();

    loop {
        tokio::select! {
            msg = receiver.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        let _ = tx.send(text);
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                }
            }

            msg = rx.recv() => {
                if let Ok(text) = msg {
                    if sender.send(Message::Text(text)).await.is_err() {
                        break;
                    }
                }
            }
        }
    }
}
