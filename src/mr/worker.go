package mr

import (
	"bufio"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"strings"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	// Your worker implementation here.

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()
	for {
		args := Args{}
		reply := Reply{}
		ok := call("Coordinator.AssignTask", &args, &reply)
		if !ok {
			log.Printf("call failed!\n")
			return
		}

		if reply.TaskType == WaitTask {
			time.Sleep(1 * time.Second)
			continue
		}

		// map task
		if reply.TaskType == MapTask {
			log.Printf("[worker %d] get a map task", reply.Idx)
			data, err := os.ReadFile(reply.Filepath)
			if err != nil {
				log.Println("Read file failed:", err)
				return
			}
			content := string(data)
			kvs := mapf(reply.Filepath, content)
			kv_mat := make([]strings.Builder, reply.NReduce)
			for i := range kvs {
				reduce_idx := ihash(kvs[i].Key) % reply.NReduce
				fmt.Fprintf(&kv_mat[reduce_idx], "%s %s\n", kvs[i].Key, kvs[i].Value)
			}

			for i := range kv_mat {
				if kv_mat[i].Len() == 0 {
					continue
				}
				err := os.WriteFile(fmt.Sprintf("mr-%d-%d", reply.Idx, i), []byte(kv_mat[i].String()), 0644)
				if err != nil {
					panic(err)
				}
			}
			args.Idx = reply.Idx
			args.TaskType = MapTask
			ok = call("Coordinator.FinishTask", &args, &reply)
			if !ok {
				log.Printf("call failed!\n")
				return
			}
			continue
		}

		// reduce task
		log.Printf("[worker %d] get a reduce task", reply.Idx)
		mp := make(map[string][]string)
		for i := 0; i < reply.MapCount; i++ {
			file, err := os.Open(fmt.Sprintf("mr-%d-%d", i, reply.Idx))
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				log.Printf("Error opening file %v: %v", file, err)
				continue
			}
			defer file.Close()

			scanner := bufio.NewScanner(file)
			for scanner.Scan() {
				line := scanner.Text()
				parts := strings.Fields(line)

				if len(parts) >= 2 {
					key := parts[0]
					value := parts[1]

					mp[key] = append(mp[key], value)
				}
			}
		}

		results := strings.Builder{}
		for k, v := range mp {
			fmt.Fprintf(&results, "%s %s\n", k, reducef(k, v))
		}
		if results.Len() > 0 {
			err := os.WriteFile(fmt.Sprintf("mr-out-%d", reply.Idx), []byte(results.String()), 0644)
			if err != nil {
				panic(err)
			}
		}
		args.Idx = reply.Idx
		args.TaskType = ReduceTask
		ok = call("Coordinator.FinishTask", &args, &reply)
		if !ok {
			log.Printf("call failed!\n")
			return
		}
	}
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
