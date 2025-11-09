use std::{
    io as stdio,
    process::exit,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    marker::PhantomData,
};
use chrono::{DateTime, Local};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    signal::ctrl_c,
    spawn,
    sync::{Mutex, mpsc},
};
use serde::{Serialize, Deserialize};

pub trait Publishable {
    type Id<'a> where Self: 'a;      // GAT - returns borrowed identifier
    
    fn extract_id<'a>(&'a self) -> Self::Id<'a>;
}

pub struct Created;
pub struct Reviewed;
pub struct Posted;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct Post<S> {
    author: String,
    content: String,
    date: String,
    like_count: u32,
    _state: PhantomData<S>,
}

impl Post<Created> {
    pub fn new(author: String, content: String) -> Self {
        Self {
            author,
            content,
            date: String::new(),
            like_count: 0,
            _state: PhantomData,
        }
    }

    pub fn review(self) -> Post<Reviewed> {
        Post {
            author: self.author,
            content: self.content,
            date: self.date,
            like_count: self.like_count,
            _state: PhantomData,
        }
    }
}

impl Post<Reviewed> {
    pub fn post(self) -> Post<Posted> {
        let now: DateTime<Local> = Local::now();
        Post {
            author: self.author,
            content: self.content,
            date: now.to_string(),
            like_count: self.like_count,
            _state: PhantomData,
        }
    }
}

impl<S> Publishable for Post<S> {
    type Id<'a> = &'a str
        where Self: 'a;
    
    fn extract_id<'a>(&'a self) -> Self::Id<'a> {
        &self.author
    }
}

#[derive(Debug, PartialEq)]
pub struct Comment<S> {
    author: String,
    content: String,
    date: String,
    like_count: u32,
    replies: Vec<String>,
    _state: PhantomData<S>,
}

impl<S> Publishable for Comment<S> {
    type Id<'a> = &'a str
        where Self: 'a;

    fn extract_id<'a>(&'a self) -> Self::Id<'a> {
        &self.author
    }
}

#[derive(Debug, PartialEq)]
pub struct Reel<S> {
    id: u32,
    author: String,
    av_size: u32,  // in bytes
    av_content: Vec<u8>,
    date: String,
    tags: Vec<String>,
    _state: PhantomData<S>,
}

impl<S> Publishable for Reel<S> {
    type Id<'a> = &'a u32
        where Self: 'a;

    fn extract_id<'a>(&'a self) -> Self::Id<'a> {
        &self.id
    }
}

