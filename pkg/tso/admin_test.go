// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tso

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/unrolled/render"

	"github.com/tikv/pd/pkg/errs"
)

type fakeResetHandler struct {
	err               error
	lastTS            uint64
	lastIgnoreSmaller bool
	lastSkipUpper     bool
	lastGroupID       uint32
}

func (h *fakeResetHandler) ResetTS(ts uint64, ignoreSmaller, skipUpperBoundCheck bool, keyspaceGroupID uint32) error {
	h.lastTS = ts
	h.lastIgnoreSmaller = ignoreSmaller
	h.lastSkipUpper = skipUpperBoundCheck
	h.lastGroupID = keyspaceGroupID
	return h.err
}

func TestAdminHandlerResetTSInvalidInput(t *testing.T) {
	re := require.New(t)
	handler := &fakeResetHandler{}
	rd := render.New()
	admin := NewAdminHandler(handler, rd)

	cases := []string{
		"{",
		`{}`,
		`{"tso":123}`,
		`{"tso":"abc"}`,
		`{"tso":"1","force-use-larger":"yes"}`,
	}
	for _, body := range cases {
		req := httptest.NewRequest(http.MethodPost, "/admin/reset-ts", strings.NewReader(body))
		w := httptest.NewRecorder()
		admin.ResetTS(w, req)
		re.Equal(http.StatusBadRequest, w.Code)
	}
}

func TestAdminHandlerResetTSResultMapping(t *testing.T) {
	re := require.New(t)
	rd := render.New()

	handler := &fakeResetHandler{err: errs.ErrEtcdTxnConflict}
	admin := NewAdminHandler(handler, rd)
	req := httptest.NewRequest(http.MethodPost, "/admin/reset-ts", strings.NewReader(`{"tso":"10"}`))
	w := httptest.NewRecorder()
	admin.ResetTS(w, req)
	re.Equal(http.StatusServiceUnavailable, w.Code)

	handler.err = errs.ErrServerNotStarted
	req = httptest.NewRequest(http.MethodPost, "/admin/reset-ts", strings.NewReader(`{"tso":"10"}`))
	w = httptest.NewRecorder()
	admin.ResetTS(w, req)
	re.Equal(http.StatusInternalServerError, w.Code)

	handler.err = errs.ErrResetUserTimestamp
	req = httptest.NewRequest(http.MethodPost, "/admin/reset-ts", strings.NewReader(`{"tso":"10"}`))
	w = httptest.NewRecorder()
	admin.ResetTS(w, req)
	re.Equal(http.StatusForbidden, w.Code)
}

func TestAdminHandlerResetTSSuccess(t *testing.T) {
	re := require.New(t)
	handler := &fakeResetHandler{}
	rd := render.New()
	admin := NewAdminHandler(handler, rd)

	req := httptest.NewRequest(http.MethodPost, "/admin/reset-ts",
		strings.NewReader(`{"tso":"123","force-use-larger":true}`))
	w := httptest.NewRecorder()
	admin.ResetTS(w, req)
	re.Equal(http.StatusOK, w.Code)
	re.Equal(uint64(123), handler.lastTS)
	re.True(handler.lastIgnoreSmaller)
	re.True(handler.lastSkipUpper)
	re.Equal(uint32(0), handler.lastGroupID)
}
