// // closures
// // goroutines

// package main
// import "sync"

// // func main() {
// // 	var a string
// // 	var wg sync.WaitGroup
// // 	wg.Add(1)
// // 	go func() {
// // 		a = "hello World" // funcitons inside the closure can mutate the variable in the parent
// // 		wg.Done() // weight group
// // 	}()
// // 	wg.Wait()
// // 	println(a)
// // }

// //output : hello world

//  // 2. calling mutliple threads/ servers for leader elections or passing prepare, accept

// //  package main
//  import "sync"

// //  func main() {
// // 	var wg sync.WaitGroup
// // 	for i:=0; i<5; i++ {
// // 		wg.Add(1)
// // 		go func(x int) {
// // 			sendRPC(x)
// // 			wg.Done()
// // 		}(i) //should pass 'i' in this way
// // 	}
// // 	wg.Wait()
// //  }

//  func sendRPC(i int) {
// 	println(i)
//  }

//  // prints all the 5 elemments in random order

//  // 3 time that periodically does something

// //  package main
// //  import "time"

// //  func main() {
// // 	time.sleep(1 * time.Second)
// // 	println("started")
// // 	go periodic()
// // 	time.sleep(5 * time.Second) // wait for a while so we can observe what ticker does
// //  }

// //  func periodic(){
// // 	for { // infinte loop
// // 		println("tick")
// // 		time.Sleep(1 * time.Second)
// // 	}
// //  }

//  // 4 one more pattern for 3 if you want to stop all the go routines once if the raft is stopped ( before 8)

//  var done bool
//  var mu sync.Mutex

// //  func main() {
// // 	time.Sleep(1 * time.Second)
// // 	println("started")
// // 	go periodic()
// // 	time.Sleep(5 * time.Second)
// // 	mu.Lock()
// // 	done = true
// // 	mu.Unlock()
// // 	println("cancelled")
// // 	time.Sleep(3 * time.Second) //observe no output
// //  }

// //  func perdioc() {
// // 	for {
// // 		println("tick")
// // 		time.Sleep(i * time.Second)
// // 		mu.Lock()
// // 		if done {
// // 			return
// // 		}
// // 		mu.Unlock()
// // 	}
// //  }

//  // 5 can change the above perdioc function something like this with raft instance rf

// //  func perdioc() {
// // 	for !rf.killed() {
// // 		println("tick")
// // 		time.Sleep(i * time.Second)
// // 	}
// //  }

// //  //6 mutex

// //  package main
// //  import "sync"
// //  import "time"

// //  func main() {
// // 	counter := 0
// //  }

//  // locks are to protext the invariance

//  //condition variables
//  // vote count code, to run until I get response from other till the majority comes

//  import "math/rand"

//  func main() {
// 	rand.Seed(time.Now().UnixNano())

// 	count:= 0
// 	finished := 0
// 	var mu sync.Mutex
// 	cond := sync.NewCond(&mu) // condition variable thiat is given a pointer to the lock

// 	for i:=0; i<10; i++ {
// 		do func() {
// 			vote := requestVote()
// 			mu.Lock()
// 			defer mu.Unlock()
// 			if vote {
// 				count++
// 			}
// 			finished++
// 			cond.Broadcast()  // used when ever we change the shared data
// 		}()
// 	}
// 	for count < 5 && finished != 10 {
// 		//wait
// 		cond.Wait() // waiting for the condiiton of the share data to become true
// 	}
// 	if count >= 5 {
// 		println("received majority votes")
// 	} else {
// 		println("lost election")
// 	}
//  }

//  // channels are queue like syncronization primities, but they dont behavce like queues
//  package main
//  import "time"
//  import "fmt"

//  func main() {
// 	c := make(chan bool)
// 	go func() {
// 		time.Sleep(1 * time.Second)
// 		<-c
// 	}()
// 	start := time.Now()
// 	c <- true //blocks until other goroutine receives
// 	fmt.Printf("send took %v\n", time.Since(start))
//  }

//  // one good exg where channels are used is producer-consumer where is you want to send some work to bunch of goroutines, that are competing some results and producing some bunch of data
//  package main

//  import "time"
//  import "math/rand"

//  func main() {
// 	c:= make(chan int)
// 	for i:=0; i<4; i++ {
// 		go doWork(c)
// 	}
// 	for {
// 		v:= <-c
// 		println(v)
// 	}
//  }

//  func doWork(c chan int) {
// 	for {
// 		time.Sleep(time.Duration(rand.Intn(1000)) * time.MilliSecond)
// 		c <- rand.Int()
// 	}
//  }