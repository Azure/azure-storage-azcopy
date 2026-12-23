// Copyright © Microsoft <wastore@microsoft.com>
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.

package azcopy

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

type fakeFinalPartDispatcher struct {
	calls int
	err   error
}

func (d *fakeFinalPartDispatcher) DispatchFinalPart() (bool, error) {
	d.calls++
	return d.err == nil, d.err
}

// Both sync finalizers end in dispatchFinalPart: the final part is dispatched
// only after the caller's BeforeFinalPart hook succeeds.
func TestSyncDispatchFinalPartRunsBeforeFinalPartHook(t *testing.T) {
	stop := errors.New("stop")
	cases := []struct {
		name         string
		hookErr      error
		noHook       bool
		dispatchErr  error
		wantErr      error
		wantDispatch int
	}{
		{name: "no hook", noHook: true, wantDispatch: 1},
		{name: "hook succeeds", wantDispatch: 1},
		{name: "hook fails", hookErr: stop, wantErr: stop, wantDispatch: 0},
		{name: "nothing scheduled is not an error", dispatchErr: NothingScheduledError, wantDispatch: 1},
		{name: "dispatch error", dispatchErr: stop, wantErr: stop, wantDispatch: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := assert.New(t)
			hookCalls := 0
			s := &syncExecutor{opts: &cookedSyncOptions{}}
			if !tc.noHook {
				s.opts.beforeFinalPart = func() error { hookCalls++; return tc.hookErr }
			}
			d := &fakeFinalPartDispatcher{err: tc.dispatchErr}

			err := s.dispatchFinalPart(d)

			if tc.wantErr != nil {
				a.ErrorIs(err, tc.wantErr)
			} else {
				a.NoError(err)
			}
			a.Equal(tc.wantDispatch, d.calls, "final part dispatches")
			if !tc.noHook {
				a.Equal(1, hookCalls, "hook runs once")
			}
		})
	}
}
