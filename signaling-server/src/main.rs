use futures::{SinkExt, StreamExt};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use warp::ws::{Message, WebSocket};
use warp::Filter;

/// A unique identifier for a room.
type RoomId = String;

/// Input message from Client
#[derive(Deserialize, Debug)]
#[serde(tag = "type", rename_all = "camelCase")]
enum ClientMessage {
    Join { 
        #[serde(alias = "roomId")]
        room_id: String, 
        role: String 
    },
    Offer { sdp: String },
    Answer { sdp: String },
    Candidate { candidate: serde_json::Value },
}

/// Output message to Client
#[derive(Serialize, Debug)]
#[serde(tag = "type", rename_all = "camelCase")]
enum ServerMessage {
    Offer { sdp: String },
    Answer { sdp: String },
    Candidate { candidate: serde_json::Value },
    Error { message: String },
    Joined { message: String },
}

/// Connected user state
struct User {
    role: String,
    tx: mpsc::UnboundedSender<Result<Message, warp::Error>>,
}

type Rooms = Arc<RwLock<HashMap<RoomId, Vec<User>>>>;

#[derive(Deserialize)]
struct ChatRequest {
    message: String,
}

#[derive(Serialize)]
struct ChatResponse {
    reply: String,
}

#[tokio::main]
async fn main() {
    let rooms = Rooms::default();
    let rooms_filter = warp::any().map(move || rooms.clone());

    let ws_route = warp::path("ws")
        .and(warp::ws())
        .and(rooms_filter.clone())
        .map(|ws: warp::ws::Ws, rooms| {
            ws.on_upgrade(move |socket| handle_connection(socket, rooms))
        });

    let translate_route = warp::path("api")
        .and(warp::path("translate"))
        .and(warp::post())
        .and(warp::body::json())
        .and_then(handle_translate);

    let cors = warp::cors()
        .allow_any_origin()
        .allow_headers(vec!["content-type"])
        .allow_methods(vec!["POST", "GET"]);

    let static_files = warp::fs::dir("../frontend");
    
    // Serve frontend at root
    let root = warp::get()
        .and(warp::path::end())
        .and(warp::fs::file("../frontend/index.html"));

    let routes = ws_route
        .or(translate_route)
        .or(root)
        .or(static_files)
        .with(cors);

    println!("Signaling server running on 0.0.0.0:8080");
    warp::serve(routes).run(([0, 0, 0, 0], 8080)).await;
}

async fn handle_connection(ws: WebSocket, rooms: Rooms) {
    let (mut user_ws_tx, mut user_ws_rx) = ws.split();
    let (tx, mut rx) = mpsc::unbounded_channel();

    // Forward messages from internal channel to WebSocket
    tokio::task::spawn(async move {
        while let Some(message) = rx.recv().await {
            if let Ok(msg) = message {
                if let Err(e) = user_ws_tx.send(msg).await {
                    eprintln!("WebSocket send error: {}", e);
                    break;
                }
            }
        }
    });

    let mut my_room_id: Option<String> = None;
    
    while let Some(result) = user_ws_rx.next().await {
        let msg = match result {
            Ok(msg) => msg,
            Err(e) => {
                eprintln!("WebSocket error: {}", e);
                break;
            }
        };

        if let Ok(text) = msg.to_str() {
            println!("Received message: {}", text); // DEBUG LOG
            match serde_json::from_str::<ClientMessage>(text) {
                Ok(client_msg) => {
                    match client_msg {
                        ClientMessage::Join { room_id, role } => {
                            my_room_id = Some(room_id.clone());
                            let user = User { role: role.clone(), tx: tx.clone() };
                            rooms.write().await.entry(room_id.clone()).or_default().push(user);
                            println!("User joined room: {} (role: {})", room_id, role);
                            
                            // Notify others in the room
                            broadcast(&Some(room_id), &rooms, ServerMessage::Joined { message: format!("{} joined", role) }, &tx).await;
                        }
                        ClientMessage::Offer { sdp } => {
                           println!("Broadcasting offer to room {:?}", my_room_id);
                           broadcast(&my_room_id, &rooms, ServerMessage::Offer { sdp }, &tx).await; 
                        }
                        ClientMessage::Answer { sdp } => {
                            println!("Broadcasting answer to room {:?}", my_room_id);
                            broadcast(&my_room_id, &rooms, ServerMessage::Answer { sdp }, &tx).await;
                        }
                        ClientMessage::Candidate { candidate } => {
                             println!("Broadcasting candidate to room {:?}", my_room_id);
                             broadcast(&my_room_id, &rooms, ServerMessage::Candidate { candidate }, &tx).await;
                        }
                    }
                },
                Err(e) => {
                    eprintln!("Failed to parse message: {} - Error: {}", text, e);
                }
            }
        } else {
             eprintln!("Received non-text message");
        }
    }

    if let Some(room_id) = my_room_id {
        let mut rooms_lock = rooms.write().await;
        if let Some(users) = rooms_lock.get_mut(&room_id) {
            users.retain(|u| !u.tx.same_channel(&tx));
            if users.is_empty() {
                rooms_lock.remove(&room_id);
            }
        }
        println!("User disconnected from room: {}", room_id);
    }
}

async fn broadcast(room_id: &Option<String>, rooms: &Rooms, msg: ServerMessage, sender_tx: &mpsc::UnboundedSender<Result<Message, warp::Error>>) {
    if let Some(room_id) = room_id {
        let rooms_lock = rooms.read().await;
        if let Some(users) = rooms_lock.get(room_id) {
            let json = serde_json::to_string(&msg).unwrap();
            for user in users {
                if !user.tx.same_channel(sender_tx) {
                    let _ = user.tx.send(Ok(Message::text(&json)));
                }
            }
        }
    }
}

async fn handle_translate(req: ChatRequest) -> Result<impl warp::Reply, warp::Rejection> {
    let api_key = std::env::var("NVIDIA_API_KEY").unwrap_or_else(|_| {
        eprintln!("NVIDIA_API_KEY not set!");
        "MISSING_KEY".to_string()
    });
    let client = Client::new();
    
    let res = client.post("https://integrate.api.nvidia.com/v1/chat/completions")
        .header("Authorization", format!("Bearer {}", api_key))
        .json(&serde_json::json!({
            "model": "meta/llama-3.1-405b-instruct",
            "messages": [{"role": "user", "content": format!("Translate the following Russian text to Mandarin Chinese. Respond ONLY with the translation, no extra text: {}", req.message)}],
            "temperature": 0.2,
            "top_p": 0.7,
            "max_tokens": 1024
        }))
        .send()
        .await;

    match res {
        Ok(resp) => {
             if let Ok(json) = resp.json::<serde_json::Value>().await {
                 if let Some(content) = json["choices"][0]["message"]["content"].as_str() {
                     return Ok(warp::reply::json(&ChatResponse { reply: content.to_string() }));
                 }
             }
             Ok(warp::reply::json(&ChatResponse { reply: "Error parsing API response".to_string() }))
        },
        Err(_) => Ok(warp::reply::json(&ChatResponse { reply: "Error calling NVIDIA API".to_string() }))
    }
}
