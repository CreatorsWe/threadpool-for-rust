// 使用 channel 实现 promise 和 future 对象,promise 包装一个函数，并返回该 future 对象
// Rc/Arc 是线程间共享引用锁，用于在多个线程间共享数据，而不是独占所有权
// 而下面的 promise/future 模型中，promise 用于设置值，future 用于获取值，future 需要独占 Receiver 的所有权，而不是与 promise 共享
use std::sync::mpsc;
pub struct Future<T> {
    receiver: mpsc::Receiver<T>,
}

impl<T> Future<T> {
    fn new(receiver: mpsc::Receiver<T>) -> Self {
        Future { receiver }
    }

    pub fn get(self) -> T {
        self.receiver.recv().unwrap()
    }
}

pub struct Promise<T> {
    func: Box<dyn FnOnce() -> T + Send + 'static>,
    sender: mpsc::Sender<T>, // Sender 实现 Clone， 可在多个线程间传递所有权
}

impl<T> Promise<T> {
    pub fn package(func: impl FnOnce() -> T + Send + 'static) -> (Self, Future<T>) {
        let (sender, receiver) = mpsc::channel();
        (
            Promise {
                func: Box::new(func),
                sender,
            },
            Future::new(receiver),
        )
    }

    pub fn execute(self) {
        let result = (self.func)();
        self.sender.send(result).unwrap();
    }
}
