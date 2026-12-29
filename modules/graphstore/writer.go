package graphstore

// Record is an immutable effect envelope. Identity is preserved across packages.
type Record struct {
	ID   ID
	Data []byte
}

// Completion records the outcome of a physical batch in this store.
type Completion struct {
	done chan struct{}
	err  error
}

func (c *Completion) Done() <-chan struct{} { return c.done }

func (c *Completion) Ready() bool {
	if c == nil {
		return true
	}

	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func (c *Completion) Wait() error {
	if c == nil {
		return nil
	}

	<-c.done

	return c.err
}

func NewCompletion() *Completion { return &Completion{done: make(chan struct{})} }

// Finish publishes the result to all waiters. The writer calls it once.
func (c *Completion) Finish(err error) {
	c.err = err
	close(c.done)
}
