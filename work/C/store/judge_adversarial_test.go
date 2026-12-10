package store

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"traderace/exchange"
)

// RecordExecution makes EXECUTED visible under the per-order lock before it
// can append the execution log and position under execMu. Holding execMu here
// models contention from a concurrent public Executions/Position reader and
// makes the otherwise narrow inconsistent snapshot deterministic.
func TestJudgeC_RecordExecutionPublishesAtomically(t *testing.T) {
	st := New()
	_, _, err := st.Create(Order{ClOrdID: "atomic", Strategy: "judge", Symbol: "BTCUSDT", Side: exchange.Buy, Qty: 0.5})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := st.Acquire(context.Background(), "atomic")
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	if err := st.MarkSending(lease); err != nil {
		t.Fatal(err)
	}

	st.execMu.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := st.RecordExecution(lease, exchange.Receipt{
			ClOrdID: "atomic", ExecID: "exec-atomic", Side: exchange.Buy, Symbol: "BTCUSDT", Qty: 0.5,
		})
		done <- err
	}()

	deadline := time.Now().Add(time.Second)
	visibleSuccessWithoutLog := false
	for time.Now().Before(deadline) {
		rec, getErr := st.Get("atomic")
		if getErr != nil {
			st.execMu.Unlock()
			t.Fatal(getErr)
		}
		if rec.State == StateExecuted {
			visibleSuccessWithoutLog = len(st.executions) == 0 && st.positions["BTCUSDT"] == 0
			break
		}
		runtime.Gosched()
	}
	st.execMu.Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if visibleSuccessWithoutLog {
		t.Fatal("order became EXECUTED before its execution log and position were recorded")
	}
}

// Create publishes an entry under Store.mu, unlocks, and then reads e.rec
// without e.mu for its return value. A concurrent state transition can race
// that read. This stress probe is intentionally assertion-free; -race is the
// oracle.
func TestJudgeC_CreatePublicationRace(t *testing.T) {
	const rounds = 30000
	st := New()
	ids := make(chan string)
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for id := range ids {
			for {
				lease, err := st.Acquire(context.Background(), id)
				if err != nil {
					runtime.Gosched()
					continue
				}
				_ = st.MarkSending(lease)
				lease.Release()
				break
			}
			done <- struct{}{}
		}
	}()
	for i := 0; i < rounds; i++ {
		id := fmt.Sprintf("publish-%05d", i)
		ids <- id
		_, _, _ = st.Create(Order{ClOrdID: id, Strategy: "judge", Symbol: "BTCUSDT", Side: exchange.Buy, Qty: 1})
		<-done
	}
	close(ids)
	wg.Wait()
}
