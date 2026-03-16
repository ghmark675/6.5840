package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.
type TaskType int

const (
	MapTask TaskType = iota
	ReduceTask
	WaitTask
)

type Args struct {
	Idx      int
	TaskType TaskType
}

type Reply struct {
	TaskType TaskType
	Filepath string
	Idx      int
	NReduce  int
	MapCount int
}
