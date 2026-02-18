use std::sync::{mpsc, Mutex, Arc};
use std::sync::mpsc::{Receiver, Sender};
use std::thread;
use std::thread::JoinHandle;


type Job = Box<dyn FnOnce() + Send + 'static>;
struct Worker {
    handle: Option<JoinHandle<()>>,
    receiver: Arc<Mutex<Receiver<Job>>>
}
impl Worker {
    pub fn new(receiver: Arc<Mutex<Receiver<Job>>>) -> Self {
        let receiver_clone = receiver.clone();
        let handle = Some(thread::spawn(move || {
            loop {
                let job = {
                    let guard = receiver_clone.lock().unwrap();
                    guard.recv()
                };
                match job {
                    Ok(job) => job(),
                    Err(_) => break,
                }
            }
        }));

        Self {
            handle,
            receiver
        }

    }
}
struct ThreadPool {
    size: usize,
    workers: Vec<Worker>,
    sender: Sender<Job>
}
impl ThreadPool {
    pub fn new(size: usize) -> Self {
        let (sender, receiver) = mpsc::channel();
        let receiver_arc = Arc::new(Mutex::new(receiver));
        let mut workers = Vec::new();
        for _ in 0..size {
            workers.push(Worker::new(receiver_arc.clone()));
        }
        Self {
            size,
            workers,
            sender
        }
    }
    pub fn execute<F>(&self, f: F)
    where
        F: FnOnce() + Send + 'static
    {
        self.sender.send(Box::new(f)).unwrap();
    }
    pub fn get_size(&self) -> usize{
        self.size
    }
}
#[cfg(test)]
mod test {
    use std::time::Duration;
    use super::*;
    #[test]
    fn creates_correct_number_of_worker(){
        let pool = ThreadPool::new(4);
        assert_eq!(pool.get_size(),4);
    }

    #[test]
    fn executes_jobs(){
        let pool = ThreadPool::new(4);
        let counter = Arc::new(Mutex::new(0));

        for _ in 0..10 {
            let counter_clone = Arc::clone(&counter);
            pool.execute(move || {
                let mut num = counter_clone.lock().unwrap();
                *num += 1;
            });
        }
        // not good to keep a time based weight 
        thread::sleep(Duration::from_millis(200));
        let result = *counter.lock().unwrap();
        assert_eq!(result,10);
    }
}


