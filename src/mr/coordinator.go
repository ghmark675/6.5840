package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type FilenameTimeKV struct {
	filename string
	atime    time.Time
}

type Coordinator struct {
	// Your definitions here.
	mutex1         sync.Mutex
	mutex2         sync.Mutex
	files          []string
	times          []time.Time
	uaIdx          int
	aIdx           int
	map_finish_cnt int
	red_finish_cnt int
	nReduce        int
}

func (c *Coordinator) isMapFinished() bool {
	return c.map_finish_cnt == len(c.files)
}

// Your code here -- RPC handlers for the worker to call.
func (c *Coordinator) AssignTask(args *Args, reply *Reply) error {
	c.mutex1.Lock()
	defer c.mutex1.Unlock()

	reply.NReduce = c.nReduce

	if !c.isMapFinished() {
		reply.TaskType = MapTask
	} else {
		reply.TaskType = ReduceTask
		reply.MapCount = c.map_finish_cnt
	}
	// assign an normal file
	if c.uaIdx < len(c.times) {
		log.Printf("[Coordinator] assign an normal file")
		if !c.isMapFinished() {
			reply.Filepath = c.files[c.uaIdx]
		}
		reply.Idx = c.uaIdx
		c.times[c.uaIdx] = time.Now()
		c.uaIdx += 1
		if c.uaIdx == 1 {
			c.aIdx = 0
		}
		return nil
	}
	for i := 0; i < len(c.times); i++ {
		if !c.times[i].IsZero() && time.Since(c.times[i]) > 10*time.Second {
			reply.Idx = i
			if c.isMapFinished() {
				reply.TaskType = ReduceTask
			} else {
				reply.TaskType = MapTask
				reply.Filepath = c.files[i]
			}
			c.times[i] = time.Now()
			return nil
		}
	}

	reply.TaskType = WaitTask
	return nil
}

func (c *Coordinator) FinishTask(args *Args, reply *Reply) error {
	c.mutex1.Lock()
	defer c.mutex1.Unlock()

	if time.Since(c.times[args.Idx]) > 10*time.Second {
		return nil
	}

	if args.TaskType == MapTask {
		c.times[args.Idx] = time.Time{}
		c.map_finish_cnt += 1
		log.Printf("worker %d finish map task", args.Idx)
		if c.map_finish_cnt == len(c.files) {
			log.Printf("map task finished")
			c.times = make([]time.Time, c.nReduce)
			c.uaIdx = 0
			c.aIdx = -1
		}
		return nil
	}

	log.Printf("worker %d finish reduce task", args.Idx)
	c.red_finish_cnt += 1
	c.times[args.Idx] = time.Time{}

	return nil
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := false
	c.mutex1.Lock()
	defer c.mutex1.Unlock()

	// Your code here.
	if c.red_finish_cnt == c.nReduce {
		ret = true
	}

	log.Printf("[Coordinator] In function Done, red_cnt: %d", c.red_finish_cnt)

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	log.Printf("make coordinator, files len %d, nReduce %d", len(files), nReduce)
	c := Coordinator{
		files:   files,
		times:   make([]time.Time, len(files)),
		uaIdx:   0,
		aIdx:    -1,
		nReduce: nReduce,
	}

	// Your code here.

	c.server(sockname)
	return &c
}
