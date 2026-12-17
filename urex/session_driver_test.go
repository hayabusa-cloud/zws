// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

// A ready bit coalesces work. The action retains ordered inputs and tickets
// independently. The table belongs to the application on the Runtime owner.
type roleJob struct {
	generation     uint64
	ready, cleanup bool
	due            time.Time
	run            func(*roleJob, time.Time, bool)
}

type roleTable struct {
	jobs     []roleJob
	budget   int
	cursor   [2]int
	first    int
	stopping bool
}

func (q *roleTable) signal(i int, g uint64) bool {
	j := &q.jobs[i]
	if j.run == nil || j.generation != g {
		return false
	}
	j.ready = true
	return true
}

// The first eligible record wins, including when its action will refuse.
// Move the cursor and consume the ready bit before invoking the action.
func (q *roleTable) selectJob(class int) *roleJob {
	i := q.cursor[class]
	for range q.jobs {
		j := &q.jobs[i]
		i++
		if i == len(q.jobs) {
			i = 0
		}
		if j.run != nil && j.ready && j.cleanup == (class == 1) {
			q.cursor[class] = i
			q.first = 1 - class
			j.ready = false
			return j
		}
	}
	return nil
}

func (q *roleTable) step(now time.Time, stop bool) urex.DriverState {
	firstStop := stop && !q.stopping
	q.stopping = q.stopping || stop
	for i := range q.jobs {
		j := &q.jobs[i]
		if firstStop || !j.due.IsZero() && !now.Before(j.due) {
			j.ready = true
			j.due = time.Time{}
		}
	}
	for range q.budget {
		j := q.selectJob(q.first)
		if j == nil {
			j = q.selectJob(1 - q.first)
		}
		if j == nil {
			break
		}
		j.run(j, now, q.stopping)
	}
	state := urex.DriverState{Retired: q.stopping}
	for i := range q.jobs {
		j := &q.jobs[i]
		if j.run == nil {
			continue
		}
		state.Retired = false
		state.Ready = state.Ready || j.ready
		if !j.due.IsZero() && (state.Deadline.IsZero() || j.due.Before(state.Deadline)) {
			state.Deadline = j.due
		}
	}
	return state
}

func TestRoleWakeDuringStep(t *testing.T) {
	q := roleTable{jobs: make([]roleJob, 1), budget: 1}
	var deliveries [3]int
	var received, drained, visits int
	publish := func(v int) {
		deliveries[received] = v
		received++
		if !q.signal(0, 2) {
			t.Fatal("no live role")
		}
	}
	q.jobs[0] = roleJob{generation: 2, run: func(j *roleJob, _ time.Time, _ bool) {
		visits++
		for drained < received {
			if deliveries[drained] != drained+1 {
				t.Fatal("reordered")
			}
			drained++
		}
		if visits == 1 {
			publish(3)
		}
	}}
	publish(1)
	publish(2)
	now := time.Unix(100, 0)
	if q.signal(0, 1) || !q.step(now, false).Ready || drained != 2 || q.step(now, false).Ready || q.step(now, false).Ready || visits != 2 || drained != 3 {
		t.Fatal(visits, drained)
	}
}

func TestRoleFairService(t *testing.T) {
	for _, budget := range []int{1, 2} {
		q := roleTable{jobs: make([]roleJob, 3), budget: budget}
		now := time.Unix(100, 0)
		var visits [3]int
		for i := range q.jobs {
			q.jobs[i] = roleJob{generation: 1, ready: true, cleanup: i == 2, run: func(j *roleJob, _ time.Time, _ bool) {
				visits[i]++
				if i != 1 {
					j.ready = true
				} // A refused attempt parks until a grant changes.
			}}
		}
		for range 8 / budget {
			q.step(now, false)
		}
		if visits != ([3]int{3, 1, 4}) {
			t.Fatal("starved collector or spinning refusal", visits)
		}
		q.signal(1, 1)
		for range 4 / budget {
			q.step(now, false)
		}
		if visits != ([3]int{4, 2, 6}) {
			t.Fatal("missed grant", visits)
		}
	}
}

func TestRoleDeadlineWithoutWait(t *testing.T) {
	var first editTurn
	var sibling wsurex.Session
	var opens, closes int
	p := newPair(t, wsurex.Options{Sessions: 2, OnOpen: func(s wsurex.Session) {
		opens++
		if opens == 1 {
			first.client = s
		} else {
			sibling = s
		}
	}, Core: zws.Options{OnClose: func(_ *zws.Conn, _ error) { closes++ }}}, wsurex.Options{Accept: accept}, zh2.Options{})
	p.open(t)
	p.open(t)
	first.typed = true
	if ok, err := first.try(edit{17, 3}, 10, 20, true); !ok || err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil || first.ct.Return() != nil {
		t.Fatal("local completion", err)
	}
	first.ct = zws.Ticket{}
	first.service(10, false)
	if first.receiving || first.k != nil || first.discards != 1 {
		t.Fatal("still waiting")
	}
	due := p.now.Add(time.Second)
	q := roleTable{budget: 1, jobs: []roleJob{{generation: 1, due: due, run: func(j *roleJob, _ time.Time, _ bool) {
		first.service(20, false)
		if err := first.client.Close(zws.CloseNormal, nil, due.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		j.run = nil
	}}}}
	if s := q.step(p.now, false); s.Ready || s.Deadline != due {
		t.Fatal("cutoff lost", s)
	}
	if s := q.step(due, false); s.Ready || !s.Deadline.IsZero() {
		t.Fatal("cutoff retained", s)
	}
	if err := p.pump(); err != nil || closes != 1 || !sibling.Valid() {
		t.Fatal("sibling lost", err)
	}
	if x := first.history.Observe().Right; x.turn != sealed || x.verdict != expired || x.value.id != 0 {
		t.Fatal(x)
	}
	tk, err := sibling.Ping(nil)
	if err != nil || p.pump() != nil || tk.Return() != nil {
		t.Fatal("sibling stalled", err)
	}
	if err := sibling.Close(zws.CloseNormal, nil, due.Add(time.Second)); err != nil || p.pump() != nil || closes != 2 {
		t.Fatal(err)
	}
}

func TestRoleStop(t *testing.T) {
	f := newEditPair(true)
	f.open()
	f.hold = true
	f.start(edit{17, 3}, 10, 20)
	dst := recoverySlot{result: receiptCollector{value: editReply{16, 7}}}
	q := roleTable{jobs: make([]roleJob, 4), budget: 2}
	var attempts int
	for i := range q.jobs {
		q.jobs[i] = roleJob{generation: 1, cleanup: i >= 2, run: func(j *roleJob, _ time.Time, stopping bool) {
			if !stopping {
				t.Fatal("admission after stop")
			}
			attempts++
			switch i {
			case 0: // Withdraw a parked opener.
			case 1:
				f.service(5, true)
			case 2:
				f.collect(f.ct)
				f.ct = zws.Ticket{}
			case 3:
				if !f.recover(&dst) {
					return
				}
			}
			j.run = nil
		}}
	}
	now := time.Unix(100, 0)
	if state := q.step(now, true); state.Retired || !state.Ready {
		t.Fatal(state)
	}
	if state := q.step(now, false); state.Retired || state.Ready || attempts != 4 || f.discards != 1 || f.returns != 1 || f.held.id != 17 {
		t.Fatal("early retirement", state)
	}
	dst = recoverySlot{}
	q.signal(3, 1)
	if !q.step(now, false).Retired || dst.result.value != (editReply{17, 10}) || dst.decision != cancelled || f.attempts != 1 || q.signal(3, 1) {
		t.Fatal("unfinished recovery")
	}
	f.close()
}

// A capacity refusal with no guaranteed wake gets one bounded retry timer.
// Clip after jitter and keep the original intent deadline across attempts.
func TestRoleContendedOpen(t *testing.T) {
	for _, mode := range []string{"both", "withdraw", "at-deadline"} {
		t.Run(mode, func(t *testing.T) {
			var live wsurex.Session
			p := newPair(t, wsurex.Options{Sessions: 1, OnOpen: func(s wsurex.Session) { live = s }}, wsurex.Options{Accept: accept}, zh2.Options{})
			p.open(t)
			q := roleTable{jobs: make([]roleJob, 2), budget: 2}
			var backoff [2]iox.Backoff
			var attempts [2]int
			var wins []int
			for i := range q.jobs {
				expires := p.now.Add(time.Second)
				if i == 0 && mode == "at-deadline" {
					expires = p.now.Add(time.Nanosecond)
				}
				q.jobs[i] = roleJob{generation: 1, ready: true, run: func(j *roleJob, now time.Time, stop bool) {
					if stop || !now.Before(expires) {
						j.run = nil
						return
					}
					attempts[i]++
					stream, err := p.a.Open(p.client, request)
					if err == iox.ErrWouldBlock {
						if stream != (zh2.StreamRef{}) {
							t.Fatal("refused with a stream")
						}
						j.due = now.Add(min(expires.Sub(now), backoff[i].NextDelay()))
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					backoff[i].Reset()
					wins = append(wins, i)
					j.run = nil
				}}
			}
			state := q.step(p.now, false)
			if state.Ready || state.Deadline.IsZero() || attempts != ([2]int{1, 1}) || len(wins) != 0 {
				t.Fatal("capacity refusal", state)
			}
			if mode == "at-deadline" && !state.Deadline.Equal(p.now.Add(time.Nanosecond)) {
				t.Fatal("unclipped retry")
			}
			if mode == "withdraw" {
				q.jobs[0].run = nil
			}
			closeLive := func() {
				if err := live.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
					t.Fatal(err)
				}
				if err := p.pump(); err != nil || live.Valid() {
					t.Fatal("close", err)
				}
			}
			closeLive()
			p.now = state.Deadline
			for i := range q.jobs {
				q.signal(i, 1)
			}
			state = q.step(p.now, false)
			if len(wins) != 1 || state.Ready {
				t.Fatal("wrong admissions", wins)
			}
			if err := p.pump(); err != nil || !live.Valid() {
				t.Fatal("new session", err)
			}
			closeLive()
			if mode == "both" {
				if wins[0] != 0 || state.Deadline.IsZero() {
					t.Fatal(wins, state)
				}
				q.step(state.Deadline, false)
				if len(wins) != 2 || wins[1] != 1 {
					t.Fatal(wins)
				}
				if err := p.pump(); err != nil || !live.Valid() {
					t.Fatal("second winner", err)
				}
				closeLive()
			} else if wins[0] != 1 || attempts[0] != 1 {
				t.Fatal("expired intent ran", wins, attempts)
			}
		})
	}
}
