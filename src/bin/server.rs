use std::{
    io as stdio,
    process::exit,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    signal::ctrl_c,
    spawn,
    sync::{Mutex, mpsc},
};
use week5_milestone_revamp::*;

/// The handle_conn function simply echoes back the bytes of data read form its same socket
///
/// Also increments / decrements the active connections count
pub async fn handle_conn(mut stream: TcpStream, counter: Arc<AtomicUsize>) -> stdio::Result<()> {
    counter.fetch_add(1, Ordering::Relaxed);
    let addr = stream.peer_addr()?.to_string();
    println!(
        "{} is now online! Clients online: {}",
        &addr,
        counter.load(Ordering::Relaxed)
    );

    let mut buf = [0; 1024];

    loop {
        match stream.read(&mut buf).await {
            Ok(0) => {
                println!("Closing the connection for {}", &addr);
                break;
            }
            Err(e) => {
                eprintln!("Error reading from the stream: {e}");
                break;
            }
            Ok(n) => {
                let post: Post<Posted> = serde_json::from_slice(&buf[0..n])?;
                let id_extracted = post.extract_id();
                let message = format!("Success! {id_extracted} posted a new post");

                if let Err(e) = stream.write(message.as_bytes()).await {
                    eprintln!("Could not write to the socket: {e}");
                    break;
                }
            }
        }
    }

    counter.fetch_sub(1, Ordering::Relaxed);
    println!(
        "{} is now offline! Clients online: {}",
        &addr,
        counter.load(Ordering::Relaxed)
    );
    Ok(())
}

/// The run_server funciton spins up the server
/// and is responsible for accepting new connecitons, delegating the connection processing
/// to the workers, and ensuring all the server-side and client-side works get finished
pub async fn run_server(counter: Arc<AtomicUsize>) -> stdio::Result<()> {
    // the initialization part: servre + channel + connection counter
    // and handles to await on all workers
    let listener = TcpListener::bind("127.0.0.1:8082").await?;
    let (tx, rx) = mpsc::channel(100);
    let mut handles = vec![];

    // we wrap the rx in Arc<Mutex>> so that each worker can get a reference to the same
    // receiver safely across threads
    let rx = Arc::new(Mutex::new(rx));

    // summon 10 workers to more-less proportionately distribute
    // 100 + 10 connections at a time
    for _ in 0..10 {
        let rx = rx.clone();
        let counter = counter.clone();

        let handle = spawn(async move {
            while let Some(conn) = rx.lock().await.recv().await {
                handle_conn(conn, counter.clone()).await.unwrap();
            }
        });
        handles.push(handle);
    }

    // spawn a server task
    let server = spawn(async move {
        loop {
            tokio::select! {
                res = listener.accept() => {
                    match res {
                        Ok((conn, _addr)) => {
                            tx.clone().send(conn).await.unwrap();
                        }
                        Err(e) => {
                            eprintln!("Could not accept the connection: {e}");
                        }
                    }
                }

                // Graceful and clean shutdown without calling any destructors
                _ = ctrl_c() => {
                    println!("\nShutting down gracefully the server");
                    exit(0);
                }
            }
        }
    });

    // responsible for awaiting on both server-side and client-side stuff
    let _ = tokio::join!(server, async {
        for handle in handles {
            let _ = handle.await;
        }
    });

    Ok(())
}

#[tokio::main]
async fn main() -> stdio::Result<()> {
    let counter = Arc::new(AtomicUsize::new(0));
    run_server(counter.clone()).await?;
    Ok(())
}
