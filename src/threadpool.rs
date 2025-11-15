use crate::promise::{Future, Promise};
use anyhow::Result;
use colored::Colorize;
use std::thread;
use std::{
    collections::VecDeque,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

pub struct ThreadPool {
    worker: Vec<thread::JoinHandle<()>>, // 线程内部无须访问
    // 因此如果想把特征作为具体的类型来传递给函数，你必须将其转换成一个特征对象：诸如 &dyn Trait 或者 Box<dyn Trait>
    // 特征对象可以实现动态多态，但是其特征必须满足以下条件：
    // 所有方法的第一个参数必须是 &self 或 &mut self（即方法必须通过实例调用）。
    // 方法不能返回 Self（因为运行时无法确定 Self 的具体类型大小）。
    // 方法的参数中不能有 Self 类型（同理，无法确定具体类型）。
    task_mutex: Arc<Mutex<VecDeque<Box<dyn FnOnce() + Send + 'static>>>>, // Task 被包装到锁中
    task_condvar: Arc<Condvar>,

    max_thread_count: usize,
    current_thread_count: Arc<AtomicUsize>,

    stop: Arc<AtomicBool>,
}

impl ThreadPool {
    pub fn new(max_thread_count: usize) -> Self {
        Self {
            worker: Vec::new(),
            task_mutex: Arc::new(Mutex::new(VecDeque::new())),
            task_condvar: Arc::new(Condvar::new()),
            max_thread_count,
            current_thread_count: Arc::new(AtomicUsize::new(0)),
            stop: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn push<T: Send + 'static>(
        &mut self,
        task: impl FnOnce() -> T + Send + 'static,
    ) -> Result<Future<T>> {
        // 包装任务成一个 promise 对象
        let (promise, result) = Promise::package(task);

        let task = move || {
            promise.execute();
        };
        if self.current_thread_count.load(Ordering::Relaxed) < self.max_thread_count {
            let current_thread_count = self.current_thread_count.clone();
            let tasks_mutex = self.task_mutex.clone();
            let task_condvar = self.task_condvar.clone();
            let stop = self.stop.clone();

            self.worker.push(thread::spawn(move || {
                let state = format!("[{:?}] worker thread is created", thread::current().id());
                println!("{}", state.green());

                task();
                loop {
                    let task = {
                        let mut tasks = tasks_mutex.lock().unwrap();
                        while tasks.is_empty() && !stop.load(Ordering::Relaxed) {
                            tasks = task_condvar.wait(tasks).unwrap();
                        }
                        if stop.load(Ordering::Relaxed) {
                            break;
                        }
                        tasks.pop_front().unwrap()
                    };
                    task();
                }
                let state = format!("[{:?}] worker thread is destroyed", thread::current().id());
                println!("{}", state.red());
            }));
            current_thread_count.fetch_add(1, Ordering::Relaxed);
        } else {
            let mut tasks = self.task_mutex.lock().unwrap();
            tasks.push_back(Box::new(task));
            self.task_condvar.notify_one();
        };
        Ok(result)
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
        self.task_condvar.notify_all();
    }

    pub fn join(self) {
        self.worker
            .into_iter()
            .for_each(|worker| worker.join().unwrap());
    }
}
