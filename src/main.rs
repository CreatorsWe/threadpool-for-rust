mod promise;
mod threadpool;
use promise::{Future, Promise};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;
use threadpool::ThreadPool;

fn add(a: i32, b: i32) -> i32 {
    a + b
}

fn say_hello() -> String {
    String::from("Hello, world!")
}

fn main() {
    let mut results = Vec::new();
    let mut pool = ThreadPool::new(4);

    for i in 0..=10 {
        results.push(pool.push(move || add(i, i * 2)).unwrap());
    }

    for result in results {
        println!("Result: {}", result.get());
    }

    pool.stop(); // 只有调用 stop 线程函数才会结束，线程才能释放

    pool.join();
}
