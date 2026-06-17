use std::any::Any;
use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;

type Job<T> = Box<dyn FnOnce(&mut T) -> Box<dyn Any + Send> + Send + 'static>;

enum Outcome {
    Value(Box<dyn Any + Send>),
    Panic(Box<dyn Any + Send>),
}

struct Task<T> {
    job: Mutex<Option<Job<T>>>,
    outcome: Mutex<Option<Outcome>>,
    ready: Condvar,
}

impl<T> Task<T> {
    fn new(job: Job<T>) -> Self {
        Self {
            job: Mutex::new(Some(job)),
            outcome: Mutex::new(None),
            ready: Condvar::new(),
        }
    }
}

pub struct Funnel<T> {
    value: UnsafeCell<T>,
    queue: Mutex<VecDeque<Arc<Task<T>>>>,
    combining: AtomicBool,
    batch_limit: usize,
}

unsafe impl<T: Send> Send for Funnel<T> {}
unsafe impl<T: Send> Sync for Funnel<T> {}

impl<T: Send> Funnel<T> {
    pub fn new(value: T) -> Self {
        Self {
            value: UnsafeCell::new(value),
            queue: Mutex::new(VecDeque::new()),
            combining: AtomicBool::new(false),
            batch_limit: 64,
        }
    }

    pub fn with_batch_limit(mut self, batch_limit: usize) -> Self {
        self.batch_limit = batch_limit.max(1);
        self
    }

    pub fn apply<R, F>(&self, f: F) -> R
    where
        R: Send + 'static,
        F: FnOnce(&mut T) -> R + Send + 'static,
    {
        let job: Job<T> = Box::new(move |value| Box::new(f(value)));
        let task = Arc::new(Task::new(job));

        lock(&self.queue).push_back(task.clone());

        self.combine();

        let mut outcome = lock(&task.outcome);

        loop {
            if let Some(outcome) = outcome.take() {
                return match outcome {
                    Outcome::Value(value) => match value.downcast::<R>() {
                        Ok(value) => *value,
                        Err(_) => panic!("funnel result type mismatch"),
                    },
                    Outcome::Panic(payload) => panic::resume_unwind(payload),
                };
            }

            outcome = task.ready.wait(outcome).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub fn into_inner(self) -> T {
        self.value.into_inner()
    }

    fn combine(&self) {
        if self
            .combining
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return;
        }

        loop {
            let mut processed = 0;

            loop {
                let task = lock(&self.queue).pop_front();

                match task {
                    Some(task) => {
                        self.run(task);
                        processed += 1;

                        if processed >= self.batch_limit {
                            processed = 0;
                            thread::yield_now();
                        }
                    }
                    None => break,
                }
            }

            self.combining.store(false, Ordering::Release);

            if lock(&self.queue).is_empty() {
                return;
            }

            if self
                .combining
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_err()
            {
                return;
            }
        }
    }

    fn run(&self, task: Arc<Task<T>>) {
        let job = lock(&task.job).take();

        let outcome = match job {
            Some(job) => {
                let result = panic::catch_unwind(AssertUnwindSafe(|| unsafe {
                    job(&mut *self.value.get())
                }));

                match result {
                    Ok(value) => Outcome::Value(value),
                    Err(payload) => Outcome::Panic(payload),
                }
            }
            None => Outcome::Panic(Box::new("task already consumed")),
        };

        *lock(&task.outcome) = Some(outcome);
        task.ready.notify_one();
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn main() {
    let funnel = Arc::new(Funnel::new(0usize).with_batch_limit(128));

    let mut threads = Vec::new();

    for _ in 0..8 {
        let funnel = funnel.clone();

        threads.push(thread::spawn(move || {
            for _ in 0..50_000 {
                funnel.apply(|n| {
                    *n += 1;
                });
            }
        }));
    }

    for thread in threads {
        thread.join().unwrap();
    }

    let total = funnel.apply(|n| *n);
    println!("counter = {total}");
    assert_eq!(total, 400_000);

    let words = Arc::new(Funnel::new(Vec::<String>::new()));
    let mut threads = Vec::new();

    for i in 0..10 {
        let words = words.clone();

        threads.push(thread::spawn(move || {
            words.apply(move |v| {
                v.push(format!("word-{i}"));
                v.len()
            })
        }));
    }

    let mut lengths = Vec::new();

    for thread in threads {
        lengths.push(thread.join().unwrap());
    }

    lengths.sort();

    let final_words = words.apply(|v| {
        v.sort();
        v.clone()
    });

    println!("lengths = {lengths:?}");
    println!("words = {final_words:?}");

    assert_eq!(lengths, (1usize..=10).collect::<Vec<_>>());
    assert_eq!(final_words.len(), 10);

    let panic_test = Arc::new(Funnel::new(5usize));

    let result = {
        let panic_test = panic_test.clone();
        thread::spawn(move || {
            panic::catch_unwind(AssertUnwindSafe(|| {
                panic_test.apply::<(), _>(|_| panic!("operation failed"));
            }))
            .is_err()
        })
        .join()
        .unwrap()
    };

    assert!(result);

    let still_works = panic_test.apply(|n| {
        *n += 1;
        *n
    });

    println!("after panic = {still_works}");
    assert_eq!(still_works, 6);
}