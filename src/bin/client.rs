use tokio::{net::TcpStream, io::{AsyncWriteExt, AsyncReadExt}};
use std::io::{self, stdin};

use week5_milestone_revamp::Post;

pub async fn run_client() -> io::Result<()> {
    let mut stream = TcpStream::connect("127.0.0.1:8082").await?;

    let mut author = String::new();
    let mut content = String::new();

    println!("Enter your author name");
    stdin()
        .read_line(&mut author)?;

    println!("Enter your content");
    stdin()
        .read_line(&mut content)?;

    let post = Post::new(author, content)
        .review()
        .post();

    let json = serde_json::to_vec(&post)?;
    stream.write_all(&json).await?;

    let mut buf = [0; 1024];
    let n = stream.read(&mut buf).await?;
    println!("Server response: {}", String::from_utf8_lossy(&buf[0..n]));
    
    Ok(())
}

#[tokio::main]
async fn main() -> io::Result<()> {
    run_client().await?;
    Ok(())
}
