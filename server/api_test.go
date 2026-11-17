package server

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

// T27 (tech.md §22.12): HTTP access. The status of every API endpoint for
// each role; the WebSocket rows are in TestWSAccessTable (v29).
func TestAccessTable(t *testing.T) {
	pw := fmt.Sprintf(`{"old":%q,"new":"another password"}`, testPassword)
	tests := []struct {
		method, path, body string
		// anonymous, no grant, read, edit, admin, disabled
		want [6]int
	}{
		{"POST", "/api/logout", "", [6]int{401, 204, 204, 204, 204, 401}},
		{"GET", "/api/me", "", [6]int{401, 200, 200, 200, 200, 401}},
		{"POST", "/api/me/password", pw, [6]int{401, 204, 204, 204, 204, 401}},
		{"GET", "/api/pages", "", [6]int{401, 200, 200, 200, 200, 401}},
		{"POST", "/api/devices", "", [6]int{401, 201, 201, 201, 201, 401}},
		{"POST", "/api/pages", `{"title":"New"}`, [6]int{401, 403, 403, 403, 201, 401}},
		{"PATCH", "/api/pages/1", `{"title":"Renamed"}`, [6]int{401, 403, 403, 403, 204, 401}},
		{"DELETE", "/api/pages/1", "", [6]int{401, 403, 403, 403, 204, 401}},
		{"GET", "/api/pages/1/grants", "", [6]int{401, 403, 403, 403, 200, 401}},
		{"PUT", "/api/pages/1/grants/2", `{"access":"read"}`, [6]int{401, 403, 403, 403, 204, 401}},
		{"DELETE", "/api/pages/1/grants/3", "", [6]int{401, 403, 403, 403, 204, 401}},
		{"GET", "/api/users", "", [6]int{401, 403, 403, 403, 200, 401}},
		{"POST", "/api/users", `{"login":"frank","password":"frank password"}`, [6]int{401, 403, 403, 403, 201, 401}},
		{"PATCH", "/api/users/2", `{"disabled":true}`, [6]int{401, 403, 403, 403, 204, 401}},
		{"DELETE", "/api/users/2", "", [6]int{401, 403, 403, 403, 204, 401}},
	}
	for _, tt := range tests {
		for i, role := range roles {
			t.Run(tt.method+" "+tt.path+"/"+role, func(t *testing.T) {
				f := newFixture(t)
				wantStatus(t, f.as(role, tt.method, tt.path, tt.body), tt.want[i], errorCode(tt.want[i]))
			})
		}
	}
}

// TestAccessLogin: POST /api/login is open to anyone; only enabled users
// with the right password get a session.
func TestAccessLogin(t *testing.T) {
	tests := []struct {
		login, password string
		want            int
	}{
		{"alice", testPassword, 204},
		{"bob", testPassword, 204},
		{"carol", testPassword, 204},
		{"root", testPassword, 204},
		{"dave", testPassword, 401}, // disabled
		{"alice", "wrong password", 401},
		{"nobody", testPassword, 401},
		{"x", testPassword, 401}, // breaks the login rule: still just a failed login
		{"ALICE", testPassword, 204},
	}
	for _, tt := range tests {
		t.Run(tt.login+"/"+tt.password, func(t *testing.T) {
			f := newFixture(t)
			rec, c := f.login(tt.login, tt.password)
			wantStatus(t, rec, tt.want, errorCode(tt.want))
			if (c != nil) != (tt.want == 204) {
				t.Fatalf("session cookie %v, want one only on success", c)
			}
		})
	}
}

// TestPagesByAccess: a user sees only the pages with a grant, an admin
// every page with edit, by ascending id (§22.7, §22.8).
func TestPagesByAccess(t *testing.T) {
	f := newFixture(t)
	type page struct {
		ID     int64  `json:"id"`
		Title  string `json:"title"`
		Access string `json:"access"`
	}
	want := map[string][]page{
		roleNoGrant: {},
		roleRead:    {{1, "Shopping", "read"}},
		roleEdit:    {{1, "Shopping", "edit"}},
		roleAdmin:   {{1, "Shopping", "edit"}, {2, "Other", "edit"}},
	}
	for role, w := range want {
		rec := f.as(role, "GET", "/api/pages", "")
		wantStatus(t, rec, 200, "")
		if got := decodeJSON[[]page](t, rec); !slices.Equal(got, w) {
			t.Errorf("%s: pages %v, want %v", role, got, w)
		}
	}
	// A grant of an admin is ignored: still edit on every page.
	if err := f.db.SetGrant(t.Context(), 2, f.ids["root"], accessRead); err != nil {
		t.Fatal(err)
	}
	if got := decodeJSON[[]page](t, f.as(roleAdmin, "GET", "/api/pages", "")); !slices.Equal(got, want[roleAdmin]) {
		t.Errorf("admin with a read grant: pages %v, want %v", got, want[roleAdmin])
	}
	// The body is [] and never null.
	if body := strings.TrimSpace(f.as(roleNoGrant, "GET", "/api/pages", "").Body.String()); body != "[]" {
		t.Errorf("no pages: body %q, want []", body)
	}
}

func TestMe(t *testing.T) {
	f := newFixture(t)
	type me struct {
		ID    int64  `json:"id"`
		Login string `json:"login"`
		Admin bool   `json:"admin"`
	}
	if got := decodeJSON[me](t, f.as(roleAdmin, "GET", "/api/me", "")); got != (me{f.ids["root"], "root", true}) {
		t.Errorf("admin: %+v", got)
	}
	if got := decodeJSON[me](t, f.as(roleRead, "GET", "/api/me", "")); got != (me{f.ids["bob"], "bob", false}) {
		t.Errorf("user: %+v", got)
	}
}

// TestLoginSession: the cookie of §22.7 and only the SHA-256 of its token in
// the database.
func TestLoginSession(t *testing.T) {
	f := newFixture(t)
	rec, c := f.login("alice", testPassword)
	wantStatus(t, rec, 204, "")
	set := rec.Header().Get("Set-Cookie")
	for _, attr := range []string{"HttpOnly", "Secure", "SameSite=Strict", "Path=/", fmt.Sprintf("Max-Age=%d", testDays*86400)} {
		if !strings.Contains(set, attr) {
			t.Errorf("Set-Cookie %q lacks %s", set, attr)
		}
	}
	hash, ok := cookieTokenHash(request("GET", "/", "", withCookie(c)))
	if !ok {
		t.Fatalf("cookie %q is not a base64url 32-byte token", c.Value)
	}
	s, ok := f.db.sessions[string(hash)]
	if !ok || s.user != f.ids["alice"] {
		t.Fatalf("no session row under the SHA-256 of the token")
	}
	if want := f.clock.Add(testDays * 24 * time.Hour); !s.expires.Equal(want) {
		t.Errorf("expires %v, want %v", s.expires, want)
	}
	wantStatus(t, f.with(c, "GET", "/api/me", ""), 200, "")
	// Two logins get two different tokens.
	_, c2 := f.login("alice", testPassword)
	if c2.Value == c.Value {
		t.Error("two logins share a token")
	}
}

// TestAdminRightsNeedAdminLogin: admin endpoints answer only a session of a
// user who is an admin at the time of the request (§19 T6.3 criterion).
func TestAdminRightsNeedAdminLogin(t *testing.T) {
	f := newFixture(t)
	_, user := f.login("alice", testPassword)
	wantStatus(t, f.with(user, "POST", "/api/pages", `{"title":"A"}`), 403, codeForbidden)
	_, root := f.login("root", testPassword)
	wantStatus(t, f.with(root, "POST", "/api/pages", `{"title":"A"}`), 201, "")
	wantStatus(t, f.with(root, "POST", "/api/users", `{"login":"erin","password":"erin password","admin":true}`), 201, "")
	_, erin := f.login("erin", "erin password")
	wantStatus(t, f.with(erin, "GET", "/api/users", ""), 200, "")

	// A demotion takes effect at the next request of the open session.
	wantStatus(t, f.with(erin, "PATCH", fmt.Sprintf("/api/users/%d", f.ids["root"]), `{"admin":false}`), 204, "")
	wantStatus(t, f.with(root, "GET", "/api/users", ""), 403, codeForbidden)
	wantStatus(t, f.with(root, "GET", "/api/me", ""), 200, "")
	// A promotion too.
	wantStatus(t, f.with(erin, "PATCH", fmt.Sprintf("/api/users/%d", f.ids["alice"]), `{"admin":true}`), 204, "")
	wantStatus(t, f.with(user, "GET", "/api/users", ""), 200, "")
}

// TestRateLimitPerLogin: the 11th failed login in the window gives 429,
// from any IP and even with the right password, until the window passes.
func TestRateLimitPerLogin(t *testing.T) {
	f := newFixture(t)
	start := f.clock
	for i := range loginMaxFailures {
		rec, _ := f.login("alice", "wrong password", withHeader("X-Forwarded-For", fmt.Sprintf("192.0.2.%d", i+1)))
		wantStatus(t, rec, 401, codeUnauthorized)
		f.clock = f.clock.Add(time.Second)
	}
	rec, _ := f.login("alice", testPassword, withHeader("X-Forwarded-For", "198.51.100.1"))
	wantStatus(t, rec, 429, codeRateLimited)
	// The login key is the lowercased login.
	rec, _ = f.login("ALICE", testPassword, withHeader("X-Forwarded-For", "198.51.100.2"))
	wantStatus(t, rec, 429, codeRateLimited)
	// Other logins from the same IP are not affected: the 429s were not counted.
	rec, _ = f.login("bob", testPassword, withHeader("X-Forwarded-For", "198.51.100.1"))
	wantStatus(t, rec, 204, "")

	// Sliding window: blocked until the first failure is 15 minutes old.
	f.clock = start.Add(loginWindow - time.Millisecond)
	rec, _ = f.login("alice", testPassword)
	wantStatus(t, rec, 429, codeRateLimited)
	f.clock = start.Add(loginWindow)
	rec, _ = f.login("alice", testPassword)
	wantStatus(t, rec, 204, "")
}

// TestRateLimitPerIP: failures under different logins from one client IP
// block that IP, not the others. The IP is the last X-Forwarded-For hop.
func TestRateLimitPerIP(t *testing.T) {
	f := newFixture(t)
	for i := range loginMaxFailures {
		// The first hop is the client's own claim and changes every time.
		xff := fmt.Sprintf("10.9.9.%d, 203.0.113.7", i)
		rec, _ := f.login(fmt.Sprintf("nobody%d", i), testPassword, withHeader("X-Forwarded-For", xff))
		wantStatus(t, rec, 401, codeUnauthorized)
	}
	rec, _ := f.login("bob", testPassword, withHeader("X-Forwarded-For", "10.0.0.1, 203.0.113.7"))
	wantStatus(t, rec, 429, codeRateLimited)
	rec, _ = f.login("bob", testPassword, withHeader("X-Forwarded-For", "203.0.113.8"))
	wantStatus(t, rec, 204, "")
}

// TestRateLimitSuccessResetsNothing (v28): a success between failures does
// not clear them.
func TestRateLimitSuccessResetsNothing(t *testing.T) {
	f := newFixture(t)
	for range loginMaxFailures - 1 {
		rec, _ := f.login("carol", "wrong password")
		wantStatus(t, rec, 401, codeUnauthorized)
	}
	rec, _ := f.login("carol", testPassword)
	wantStatus(t, rec, 204, "")
	rec, _ = f.login("carol", "wrong password")
	wantStatus(t, rec, 401, codeUnauthorized)
	rec, _ = f.login("carol", testPassword)
	wantStatus(t, rec, 429, codeRateLimited)
}

// TestRateLimitCountsEveryFailure: unknown logins, malformed logins and
// disabled users all count under the IP.
func TestRateLimitCountsEveryFailure(t *testing.T) {
	f := newFixture(t)
	for i := range loginMaxFailures {
		login := []string{"nobody", "x", "dave"}[i%3]
		rec, _ := f.login(login, testPassword)
		wantStatus(t, rec, 401, codeUnauthorized)
	}
	rec, _ := f.login("alice", testPassword)
	wantStatus(t, rec, 429, codeRateLimited)
}

// unsafeEndpoints are every non-GET API request of T6.3.
var unsafeEndpoints = []struct{ method, path, body string }{
	{"POST", "/api/login", `{"login":"alice","password":"correct horse battery"}`},
	{"POST", "/api/logout", ""},
	{"POST", "/api/me/password", `{"old":"correct horse battery","new":"another password"}`},
	{"POST", "/api/pages", `{"title":"New"}`},
	{"PATCH", "/api/pages/1", `{"title":"Renamed"}`},
	{"DELETE", "/api/pages/1", ""},
	{"PUT", "/api/pages/1/grants/2", `{"access":"read"}`},
	{"DELETE", "/api/pages/1/grants/3", ""},
	{"POST", "/api/users", `{"login":"frank","password":"frank password"}`},
	{"PATCH", "/api/users/2", `{"disabled":true}`},
	{"DELETE", "/api/users/2", ""},
	{"POST", "/api/nope", "{}"},
}

// TestOriginCheck: a missing or wrong Origin gives 403 for every non-GET
// API request and every /ws/ request, before the session check (§22.7).
func TestOriginCheck(t *testing.T) {
	origins := []string{"", "https://evil.example", "http://lists.example.org", "https://lists.example.org:8443", "https://lists.example.org.evil.example", "null"}
	for _, e := range unsafeEndpoints {
		for _, origin := range origins {
			for _, role := range []string{roleAnon, roleAdmin} {
				t.Run(e.method+" "+e.path+"/"+origin+"/"+role, func(t *testing.T) {
					f := newFixture(t)
					wantStatus(t, f.as(role, e.method, e.path, e.body, withHeader("Origin", origin)), 403, codeOrigin)
				})
			}
		}
	}
	f := newFixture(t)
	for _, origin := range origins {
		// WebSocket: the upgrade is a GET, and still checked.
		ws := func(r *http.Request) {
			r.Header.Set("Connection", "Upgrade")
			r.Header.Set("Upgrade", "websocket")
		}
		wantStatus(t, f.as(roleEdit, "GET", "/ws/pages/1", "", ws, withHeader("Origin", origin)), 403, codeOrigin)
		wantStatus(t, f.as(roleAnon, "GET", "/ws/x", "", withHeader("Origin", origin)), 403, codeOrigin)
		// A path that the mux cleans into /api/ is checked as /api/.
		wantStatus(t, f.as(roleAdmin, "POST", "/x/../api/pages", `{"title":"New"}`, withHeader("Origin", origin)), 403, codeOrigin)
		// GET API requests are not checked.
		wantStatus(t, f.as(roleAdmin, "GET", "/api/me", "", withHeader("Origin", origin)), 200, "")
	}
	// The right Origin passes: a plain GET that is no upgrade then gets the
	// library's 426 (§22.8 v29), and other /ws/ paths are 404.
	if rec := f.as(roleEdit, "GET", "/ws/pages/1", "", withHeader("Origin", testOrigin)); rec.Code != http.StatusUpgradeRequired {
		t.Errorf("GET /ws/pages/1 without an upgrade: status %d, want 426", rec.Code)
	}
	wantStatus(t, f.as(roleEdit, "GET", "/ws/x", "", withHeader("Origin", testOrigin)), 404, codeNotFound)
}

// TestContentTypeCheck: a non-GET API request without application/json is
// 400, before the session check (§22.7, v28).
func TestContentTypeCheck(t *testing.T) {
	for _, e := range unsafeEndpoints {
		for _, ct := range []string{"", "text/plain", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x", "application/jsonx", "application/json;;"} {
			t.Run(e.method+" "+e.path+"/"+ct, func(t *testing.T) {
				f := newFixture(t)
				wantStatus(t, f.as(roleAnon, e.method, e.path, e.body, withHeader("Content-Type", ct)), 400, codeInvalid)
			})
		}
	}
	f := newFixture(t)
	wantStatus(t, f.as(roleAdmin, "POST", "/api/pages", `{"title":"A"}`, withHeader("Content-Type", "application/json; charset=utf-8")), 201, "")
	wantStatus(t, f.as(roleAdmin, "POST", "/api/pages", `{"title":"A"}`, withHeader("Content-Type", "Application/JSON")), 201, "")
}

// TestJSONRules (v28): one object of known fields, at most 16 KiB.
func TestJSONRules(t *testing.T) {
	tests := []struct {
		name, method, path, body string
		status                   int
		code                     string
	}{
		{"unknown field", "POST", "/api/pages", `{"title":"A","x":1}`, 400, codeInvalid},
		{"trailing object", "POST", "/api/pages", `{"title":"A"} {}`, 400, codeInvalid},
		{"trailing garbage", "POST", "/api/pages", `{"title":"A"}x`, 400, codeInvalid},
		{"null", "POST", "/api/pages", `null`, 400, codeInvalid},
		{"array", "POST", "/api/pages", `[{"title":"A"}]`, 400, codeInvalid},
		{"empty body", "POST", "/api/pages", ``, 400, codeInvalid},
		{"not JSON", "POST", "/api/pages", `title=A`, 400, codeInvalid},
		{"wrong type", "POST", "/api/pages", `{"title":5}`, 400, codeInvalid},
		{"wrong type of admin", "POST", "/api/users", `{"login":"frank","password":"frank password","admin":"yes"}`, 400, codeInvalid},
		{"missing title", "POST", "/api/pages", `{}`, 400, codeInvalid},
		{"empty patch", "PATCH", "/api/users/2", `{}`, 400, codeInvalid},
		{"login body", "POST", "/api/login", `{"login":"alice"} 1`, 400, codeInvalid},
		{"too large", "POST", "/api/pages", `{"title":"` + strings.Repeat(" ", maxBodyBytes) + `"}`, 413, codeTooLarge},
		{"whitespace around", "POST", "/api/pages", " \n{\"title\":\"A\"}\n ", 201, ""},
		{"exactly the limit", "POST", "/api/pages", `{"title":"A"}` + strings.Repeat(" ", maxBodyBytes-len(`{"title":"A"}`)), 201, ""},
		{"admin optional", "POST", "/api/users", `{"login":"frank","password":"frank password"}`, 201, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			wantStatus(t, f.as(roleAdmin, tt.method, tt.path, tt.body), tt.status, tt.code)
		})
	}
	f := newFixture(t)
	wantStatus(t, f.as(roleAdmin, "POST", "/api/users", `{"login":"frank","password":"frank password"}`), 201, "")
	if f.user("frank").Admin {
		t.Error("a user created without admin is an admin")
	}
	// Endpoints without a request body ignore it.
	wantStatus(t, f.as(roleAdmin, "DELETE", "/api/pages/2", "not json"), 204, "")
}

// TestInputRules: the login, password, title and access rules of §22.7.
func TestInputRules(t *testing.T) {
	user := func(login, pw string) string {
		return fmt.Sprintf(`{"login":%q,"password":%q}`, login, pw)
	}
	tests := []struct {
		name, method, path, body string
		status                   int
		code                     string
	}{
		{"login lowercased", "POST", "/api/users", user("Frank.B-1_", "frank password"), 201, ""},
		{"login 3", "POST", "/api/users", user("abc", "frank password"), 201, ""},
		{"login 32", "POST", "/api/users", user(strings.Repeat("a", 32), "frank password"), 201, ""},
		{"login 2", "POST", "/api/users", user("ab", "frank password"), 400, codeInvalid},
		{"login 33", "POST", "/api/users", user(strings.Repeat("a", 33), "frank password"), 400, codeInvalid},
		{"login space", "POST", "/api/users", user("frank b", "frank password"), 400, codeInvalid},
		{"login unicode", "POST", "/api/users", user("франк", "frank password"), 400, codeInvalid},
		{"login taken", "POST", "/api/users", user("alice", "frank password"), 409, codeLoginTaken},
		{"login taken in other case", "POST", "/api/users", user("ALICE", "frank password"), 409, codeLoginTaken},
		{"password 9 bytes", "POST", "/api/users", user("frank", "123456789"), 400, codeInvalid},
		{"password 10 bytes", "POST", "/api/users", user("frank", "1234567890"), 201, ""},
		{"password 10 bytes in 5 letters", "POST", "/api/users", user("frank", "єєєєє"), 201, ""},
		{"password 128 bytes", "POST", "/api/users", user("frank", strings.Repeat("p", 128)), 201, ""},
		{"password 129 bytes", "POST", "/api/users", user("frank", strings.Repeat("p", 129)), 400, codeInvalid},
		{"password spaces kept", "POST", "/api/users", user("frank", "    a     "), 201, ""},
		{"patch password short", "PATCH", "/api/users/2", `{"password":"short"}`, 400, codeInvalid},
		{"own new password short", "POST", "/api/me/password", fmt.Sprintf(`{"old":%q,"new":"short"}`, testPassword), 400, codeInvalid},
		{"title empty", "POST", "/api/pages", `{"title":""}`, 400, codeInvalid},
		{"title 100 letters", "POST", "/api/pages", `{"title":"` + strings.Repeat("ї", 100) + `"}`, 201, ""},
		{"title 101 letters", "POST", "/api/pages", `{"title":"` + strings.Repeat("ї", 101) + `"}`, 400, codeInvalid},
		{"rename empty", "PATCH", "/api/pages/1", `{"title":""}`, 400, codeInvalid},
		{"access write", "PUT", "/api/pages/1/grants/2", `{"access":"write"}`, 400, codeInvalid},
		{"access empty", "PUT", "/api/pages/1/grants/2", `{}`, 400, codeInvalid},
		{"access Edit", "PUT", "/api/pages/1/grants/2", `{"access":"Edit"}`, 400, codeInvalid},
		{"access edit", "PUT", "/api/pages/1/grants/2", `{"access":"edit"}`, 204, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			wantStatus(t, f.as(roleAdmin, tt.method, tt.path, tt.body), tt.status, tt.code)
		})
	}
	f := newFixture(t)
	wantStatus(t, f.as(roleAdmin, "POST", "/api/users", user("Frank", "  frank password  ")), 201, "")
	frank := f.user("frank")
	if !verifyPassword(frank.PasswordHash, "  frank password  ") {
		t.Error("the stored hash does not verify the untrimmed password")
	}
	rec, _ := f.login("FRANK", "  frank password  ")
	wantStatus(t, rec, 204, "")
	wantStatus(t, f.as(roleAdmin, "POST", "/api/pages", `{"title":"  padded  "}`), 201, "")
	if got := f.db.pages[3].title; got != "  padded  " {
		t.Errorf("title %q, want it untrimmed", got)
	}
}

// TestPathsAndOrder (v28): ids, unknown routes, and the order of the
// checks: role before body before existence.
func TestPathsAndOrder(t *testing.T) {
	tests := []struct {
		name, role, method, path, body string
		status                         int
		code                           string
	}{
		{"id letters", roleAdmin, "DELETE", "/api/pages/abc", "", 404, codeNotFound},
		{"id zero", roleAdmin, "DELETE", "/api/pages/0", "", 404, codeNotFound},
		{"id negative", roleAdmin, "DELETE", "/api/pages/-1", "", 404, codeNotFound},
		{"id plus", roleAdmin, "DELETE", "/api/pages/+1", "", 404, codeNotFound},
		{"id leading zero", roleAdmin, "DELETE", "/api/pages/01", "", 404, codeNotFound},
		{"id overflow", roleAdmin, "DELETE", "/api/pages/9223372036854775808", "", 404, codeNotFound},
		{"missing page", roleAdmin, "DELETE", "/api/pages/99", "", 404, codeNotFound},
		{"rename missing page", roleAdmin, "PATCH", "/api/pages/99", `{"title":"A"}`, 404, codeNotFound},
		{"grants of missing page", roleAdmin, "GET", "/api/pages/99/grants", "", 404, codeNotFound},
		{"grant on missing page", roleAdmin, "PUT", "/api/pages/99/grants/2", `{"access":"read"}`, 404, codeNotFound},
		{"grant for missing user", roleAdmin, "PUT", "/api/pages/1/grants/99", `{"access":"read"}`, 404, codeNotFound},
		{"grant for bad user id", roleAdmin, "PUT", "/api/pages/1/grants/x", `{"access":"read"}`, 404, codeNotFound},
		{"remove grant of missing user", roleAdmin, "DELETE", "/api/pages/1/grants/99", "", 404, codeNotFound},
		{"remove grant on missing page", roleAdmin, "DELETE", "/api/pages/99/grants/2", "", 404, codeNotFound},
		{"remove missing grant", roleAdmin, "DELETE", "/api/pages/2/grants/2", "", 204, ""},
		{"patch missing user", roleAdmin, "PATCH", "/api/users/99", `{"admin":true}`, 404, codeNotFound},
		{"delete missing user", roleAdmin, "DELETE", "/api/users/99", "", 404, codeNotFound},
		{"unknown path", roleAdmin, "GET", "/api/nope", "", 404, codeNotFound},
		{"unknown path anonymous", roleAnon, "GET", "/api/nope", "", 404, codeNotFound},
		{"wrong method", roleAdmin, "PUT", "/api/me", "{}", 404, codeNotFound},
		{"wrong method on pages", roleAdmin, "DELETE", "/api/pages", "", 404, codeNotFound},
		{"user on missing id", roleRead, "DELETE", "/api/pages/99", "", 403, codeForbidden},
		{"user on bad id", roleRead, "DELETE", "/api/pages/abc", "", 403, codeForbidden},
		{"anonymous on missing id", roleAnon, "DELETE", "/api/users/99", "", 401, codeUnauthorized},
		{"bad body before missing id", roleAdmin, "PATCH", "/api/pages/99", `{"title":""}`, 400, codeInvalid},
		{"bad body before bad id", roleAdmin, "PUT", "/api/pages/x/grants/y", `{"access":"no"}`, 400, codeInvalid},
		{"bad body of user", roleRead, "POST", "/api/users", `{"x":1}`, 403, codeForbidden},
		{"bad body anonymous", roleAnon, "POST", "/api/pages", `{"x":1}`, 401, codeUnauthorized},
		{"bad cookie", roleAnon, "GET", "/api/me", "", 401, codeUnauthorized},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			wantStatus(t, f.as(tt.role, tt.method, tt.path, tt.body), tt.status, tt.code)
		})
	}
	f := newFixture(t)
	for _, v := range []string{"", "x", "AAAA", strings.Repeat("A", 43) + "=", strings.Repeat("A", 44)} {
		c := &http.Cookie{Name: sessionCookie, Value: v}
		wantStatus(t, f.with(c, "GET", "/api/me", ""), 401, codeUnauthorized)
	}
}

// TestLastAdmin: removing, disabling or demoting the last enabled admin is
// 409 (§22.7).
func TestLastAdmin(t *testing.T) {
	f := newFixture(t)
	root := fmt.Sprintf("/api/users/%d", f.ids["root"])
	wantStatus(t, f.as(roleAdmin, "DELETE", root, ""), 409, codeLastAdmin)
	wantStatus(t, f.as(roleAdmin, "PATCH", root, `{"admin":false}`), 409, codeLastAdmin)
	wantStatus(t, f.as(roleAdmin, "PATCH", root, `{"disabled":true}`), 409, codeLastAdmin)
	wantStatus(t, f.as(roleAdmin, "PATCH", root, `{"admin":true,"disabled":false}`), 204, "")
	// A disabled admin does not count.
	wantStatus(t, f.as(roleAdmin, "PATCH", fmt.Sprintf("/api/users/%d", f.ids["dave"]), `{"admin":true}`), 204, "")
	wantStatus(t, f.as(roleAdmin, "PATCH", root, `{"admin":false}`), 409, codeLastAdmin)
	if u := f.user("root"); !u.Admin || u.Disabled {
		t.Fatalf("a refused change changed root: %+v", u)
	}

	// With a second enabled admin, the first can go, and then the second
	// is the last one.
	wantStatus(t, f.as(roleAdmin, "POST", "/api/users", `{"login":"erin","password":"erin password","admin":true}`), 201, "")
	erinID := f.user("erin").ID
	erin := f.session(erinID, 0xEE)
	wantStatus(t, f.with(erin, "PATCH", root, `{"disabled":true}`), 204, "")
	erinPath := fmt.Sprintf("/api/users/%d", erinID)
	wantStatus(t, f.with(erin, "DELETE", erinPath, ""), 409, codeLastAdmin)
	wantStatus(t, f.with(erin, "PATCH", erinPath, `{"admin":false}`), 409, codeLastAdmin)
	wantStatus(t, f.with(erin, "PATCH", root, `{"disabled":false}`), 204, "")
	wantStatus(t, f.with(erin, "DELETE", erinPath, ""), 204, "")
	wantStatus(t, f.with(erin, "GET", "/api/me", ""), 401, codeUnauthorized)
}

// TestChangesTakeEffectAtOnce: a password change, a disable or a delete
// drops the user's sessions, except the session that changed its own
// password (§22.7).
func TestChangesTakeEffectAtOnce(t *testing.T) {
	t.Run("own password", func(t *testing.T) {
		f := newFixture(t)
		other := f.session(f.ids["alice"], 0xA1)
		body := fmt.Sprintf(`{"old":%q,"new":"alice new password"}`, testPassword)
		wantStatus(t, f.as(roleNoGrant, "POST", "/api/me/password", body), 204, "")
		wantStatus(t, f.as(roleNoGrant, "GET", "/api/me", ""), 200, "")
		wantStatus(t, f.with(other, "GET", "/api/me", ""), 401, codeUnauthorized)
		rec, _ := f.login("alice", testPassword)
		wantStatus(t, rec, 401, codeUnauthorized)
		rec, _ = f.login("alice", "alice new password")
		wantStatus(t, rec, 204, "")
	})
	t.Run("wrong old password", func(t *testing.T) {
		f := newFixture(t)
		other := f.session(f.ids["alice"], 0xA1)
		wantStatus(t, f.as(roleNoGrant, "POST", "/api/me/password", `{"old":"not my password","new":"alice new password"}`), 403, codeForbidden)
		wantStatus(t, f.with(other, "GET", "/api/me", ""), 200, "")
		if !verifyPassword(f.user("alice").PasswordHash, testPassword) {
			t.Error("a refused change changed the password")
		}
	})
	for name, body := range map[string]string{
		"admin sets password": `{"password":"set by the admin"}`,
		"admin disables":      `{"disabled":true}`,
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			other := f.session(f.ids["alice"], 0xA1)
			wantStatus(t, f.as(roleAdmin, "PATCH", fmt.Sprintf("/api/users/%d", f.ids["alice"]), body), 204, "")
			wantStatus(t, f.as(roleNoGrant, "GET", "/api/me", ""), 401, codeUnauthorized)
			wantStatus(t, f.with(other, "GET", "/api/me", ""), 401, codeUnauthorized)
			if n := f.db.sessionCount(f.ids["alice"]); n != 0 {
				t.Errorf("%d sessions left", n)
			}
			wantStatus(t, f.as(roleAdmin, "GET", "/api/me", ""), 200, "")
		})
	}
	t.Run("admin promotes", func(t *testing.T) {
		f := newFixture(t)
		wantStatus(t, f.as(roleAdmin, "PATCH", fmt.Sprintf("/api/users/%d", f.ids["alice"]), `{"admin":true}`), 204, "")
		wantStatus(t, f.as(roleNoGrant, "GET", "/api/users", ""), 200, "")
	})
	t.Run("disabled user cannot log in", func(t *testing.T) {
		f := newFixture(t)
		wantStatus(t, f.as(roleAdmin, "PATCH", fmt.Sprintf("/api/users/%d", f.ids["alice"]), `{"disabled":true}`), 204, "")
		rec, _ := f.login("alice", testPassword)
		wantStatus(t, rec, 401, codeUnauthorized)
		wantStatus(t, f.as(roleAdmin, "PATCH", fmt.Sprintf("/api/users/%d", f.ids["alice"]), `{"disabled":false}`), 204, "")
		rec, _ = f.login("alice", testPassword)
		wantStatus(t, rec, 204, "")
	})
	t.Run("admin deletes", func(t *testing.T) {
		f := newFixture(t)
		wantStatus(t, f.as(roleAdmin, "DELETE", fmt.Sprintf("/api/users/%d", f.ids["carol"]), ""), 204, "")
		wantStatus(t, f.as(roleEdit, "GET", "/api/me", ""), 401, codeUnauthorized)
		rec, _ := f.login("carol", testPassword)
		wantStatus(t, rec, 401, codeUnauthorized)
		gs := decodeJSON[[]grantJSON](t, f.as(roleAdmin, "GET", "/api/pages/1/grants", ""))
		for _, g := range gs {
			if g.Login == "carol" {
				t.Error("the grant of a deleted user is still listed")
			}
		}
	})
	t.Run("admin sets own password", func(t *testing.T) {
		f := newFixture(t)
		other := f.session(f.ids["root"], 0xB1)
		wantStatus(t, f.as(roleAdmin, "PATCH", fmt.Sprintf("/api/users/%d", f.ids["root"]), `{"password":"root new password"}`), 204, "")
		wantStatus(t, f.as(roleAdmin, "GET", "/api/me", ""), 200, "")
		wantStatus(t, f.with(other, "GET", "/api/me", ""), 401, codeUnauthorized)
	})
}

func TestLogout(t *testing.T) {
	f := newFixture(t)
	_, c := f.login("alice", testPassword)
	other := f.cookies[roleNoGrant]
	rec := f.with(c, "POST", "/api/logout", "")
	wantStatus(t, rec, 204, "")
	set := rec.Header().Get("Set-Cookie")
	for _, attr := range []string{"sid=;", "Max-Age=0", "HttpOnly", "Secure", "SameSite=Strict", "Path=/"} {
		if !strings.Contains(set, attr) {
			t.Errorf("Set-Cookie %q lacks %s", set, attr)
		}
	}
	wantStatus(t, f.with(c, "GET", "/api/me", ""), 401, codeUnauthorized)
	wantStatus(t, f.with(c, "POST", "/api/logout", ""), 401, codeUnauthorized)
	// Only that session is gone.
	wantStatus(t, f.with(other, "GET", "/api/me", ""), 200, "")
}

// TestSessionExpiry: the lifetime is absolute, so use does not extend it.
func TestSessionExpiry(t *testing.T) {
	f := newFixture(t)
	_, c := f.login("alice", testPassword)
	start := f.clock
	f.clock = start.Add(testDays*24*time.Hour - time.Second)
	wantStatus(t, f.with(c, "GET", "/api/me", ""), 200, "")
	f.clock = start.Add(testDays * 24 * time.Hour)
	wantStatus(t, f.with(c, "GET", "/api/me", ""), 401, codeUnauthorized)
}

// TestCleanup: the hourly job deletes the expired sessions and the stale
// rate-limit keys.
func TestCleanup(t *testing.T) {
	f := newFixture(t)
	rec, _ := f.login("nobody", "wrong password")
	wantStatus(t, rec, 401, codeUnauthorized)
	if f.srv.limiter.size() != 2 {
		t.Fatalf("limiter keys %d, want 2 (login and IP)", f.srv.limiter.size())
	}
	fresh := f.clock
	f.clock = f.clock.Add(time.Hour)
	_, c := f.login("alice", testPassword)
	f.clock = fresh.Add(testDays * 24 * time.Hour)
	f.srv.cleanup(t.Context())
	if f.srv.limiter.size() != 0 {
		t.Errorf("limiter keys %d after the window, want 0", f.srv.limiter.size())
	}
	if n := len(f.db.sessions); n != 1 {
		t.Errorf("%d sessions after cleanup, want only the later login", n)
	}
	wantStatus(t, f.with(c, "GET", "/api/me", ""), 200, "")
}

func TestUsersResponse(t *testing.T) {
	f := newFixture(t)
	rec := f.as(roleAdmin, "GET", "/api/users", "")
	wantStatus(t, rec, 200, "")
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("Cache-Control %q, want no-store", cc)
	}
	us := decodeJSON[[]userJSON](t, rec)
	var logins []string
	for _, u := range us {
		logins = append(logins, u.Login)
		// memDB stamps 2026-11-16 21:17:41.123456789 +02:00.
		if u.CreatedAt != "2026-11-16T19:17:41Z" {
			t.Errorf("%s: created_at %q, want RFC 3339 in UTC with seconds", u.Login, u.CreatedAt)
		}
	}
	if want := []string{"alice", "bob", "carol", "dave", "root"}; !slices.Equal(logins, want) {
		t.Errorf("logins %v, want %v", logins, want)
	}
	if u := us[3]; u.ID != f.ids["dave"] || !u.Disabled || u.Admin {
		t.Errorf("dave: %+v", u)
	}
	if u := us[4]; u.ID != f.ids["root"] || u.Disabled || !u.Admin {
		t.Errorf("root: %+v", u)
	}
	if strings.Contains(rec.Body.String(), "argon2") {
		t.Error("the user list carries password hashes")
	}
	created := decodeJSON[struct{ ID int64 }](t, f.as(roleAdmin, "POST", "/api/users", `{"login":"frank","password":"frank password","admin":true}`))
	if u := f.user("frank"); u.ID != created.ID || !u.Admin {
		t.Errorf("created %d, stored %+v", created.ID, u)
	}
}

func TestGrantsResponse(t *testing.T) {
	f := newFixture(t)
	gs := decodeJSON[[]grantJSON](t, f.as(roleAdmin, "GET", "/api/pages/1/grants", ""))
	want := []grantJSON{{f.ids["bob"], "bob", "read"}, {f.ids["carol"], "carol", "edit"}, {f.ids["dave"], "dave", "edit"}}
	if !slices.Equal(gs, want) {
		t.Errorf("grants %v, want %v", gs, want)
	}
	// PUT replaces, DELETE removes.
	wantStatus(t, f.as(roleAdmin, "PUT", fmt.Sprintf("/api/pages/1/grants/%d", f.ids["bob"]), `{"access":"edit"}`), 204, "")
	wantStatus(t, f.as(roleAdmin, "DELETE", fmt.Sprintf("/api/pages/1/grants/%d", f.ids["carol"]), ""), 204, "")
	wantStatus(t, f.as(roleAdmin, "DELETE", fmt.Sprintf("/api/pages/1/grants/%d", f.ids["carol"]), ""), 204, "")
	gs = decodeJSON[[]grantJSON](t, f.as(roleAdmin, "GET", "/api/pages/1/grants", ""))
	want = []grantJSON{{f.ids["bob"], "bob", "edit"}, {f.ids["dave"], "dave", "edit"}}
	if !slices.Equal(gs, want) {
		t.Errorf("grants %v, want %v", gs, want)
	}
	if body := strings.TrimSpace(f.as(roleAdmin, "GET", "/api/pages/2/grants", "").Body.String()); body != "[]" {
		t.Errorf("no grants: body %q, want []", body)
	}
	// The change is visible to the user at once.
	type page struct{ Access string }
	if ps := decodeJSON[[]page](t, f.as(roleRead, "GET", "/api/pages", "")); len(ps) != 1 || ps[0].Access != "edit" {
		t.Errorf("bob's pages %v, want one with edit", ps)
	}
	if ps := decodeJSON[[]page](t, f.as(roleEdit, "GET", "/api/pages", "")); len(ps) != 0 {
		t.Errorf("carol's pages %v, want none", ps)
	}
}

// TestCreatePage: the state is the ListDoc bottom of a new hub page and the
// epoch is in [1, 2⁶³) (§22.6, §22.8).
func TestCreatePage(t *testing.T) {
	f := newFixture(t)
	epochs := map[uint64]bool{}
	for i := range 3 {
		rec := f.as(roleAdmin, "POST", "/api/pages", `{"title":"Нова сторінка"}`)
		wantStatus(t, rec, 201, "")
		got := decodeJSON[struct {
			ID    int64  `json:"id"`
			Title string `json:"title"`
		}](t, rec)
		if got.ID != int64(3+i) || got.Title != "Нова сторінка" {
			t.Fatalf("created %+v", got)
		}
		p := f.db.pages[got.ID]
		if p.epoch == 0 || p.epoch > math.MaxInt64 {
			t.Errorf("epoch %d outside [1, 2^63)", p.epoch)
		}
		epochs[p.epoch] = true
		page, err := hub.LoadPage(hub.Snapshot{Epoch: p.epoch, Seq: 0, Floor: 1, State: p.state}, hub.Limits{})
		if err != nil {
			t.Fatalf("stored state does not load as a page: %v", err)
		}
		if want := hub.NewPage(p.epoch, hub.Limits{}).ValueBytes(); string(page.ValueBytes()) != string(want) {
			t.Errorf("stored state is not the bottom")
		}
	}
	if len(epochs) != 3 {
		t.Errorf("epochs %v are not distinct", epochs)
	}
	wantStatus(t, f.as(roleAdmin, "PATCH", "/api/pages/3", `{"title":"Інша"}`), 204, "")
	if f.db.pages[3].title != "Інша" {
		t.Errorf("title %q after rename", f.db.pages[3].title)
	}
	wantStatus(t, f.as(roleAdmin, "DELETE", "/api/pages/1", ""), 204, "")
	if ps := decodeJSON[[]pageJSON](t, f.as(roleRead, "GET", "/api/pages", "")); len(ps) != 0 {
		t.Errorf("pages %v after the delete", ps)
	}
}

// TestDatabaseError: a store failure is 500 internal and the log names no
// secret.
func TestDatabaseError(t *testing.T) {
	f := newFixture(t)
	var logs strings.Builder
	f.srv.log = jsonLog(&logs)
	f.db.fail = errors.New("connection reset")
	body := fmt.Sprintf(`{"login":"alice","password":%q}`, testPassword)
	wantStatus(t, f.serve(request("POST", "/api/login", body)), 500, codeInternal)
	wantStatus(t, f.as(roleAdmin, "GET", "/api/me", ""), 500, codeInternal)
	if !strings.Contains(logs.String(), "connection reset") {
		t.Errorf("log %q lacks the error", logs.String())
	}
	if strings.Contains(logs.String(), testPassword) || strings.Contains(logs.String(), f.cookies[roleAdmin].Value) {
		t.Errorf("log %q carries a secret", logs.String())
	}
}

// TestLogsCarryNoSecrets: successful requests log no password, hash or
// token either (§14).
func TestLogsCarryNoSecrets(t *testing.T) {
	f := newFixture(t)
	var logs strings.Builder
	f.srv.log = jsonLog(&logs)
	_, c := f.login("root", testPassword)
	f.with(c, "POST", "/api/users", `{"login":"frank","password":"frank password"}`)
	f.with(c, "PATCH", fmt.Sprintf("/api/users/%d", f.ids["alice"]), `{"password":"alice password 2"}`)
	f.with(c, "POST", "/api/me/password", fmt.Sprintf(`{"old":%q,"new":"root password 2"}`, testPassword))
	secret := regexp.MustCompile(`correct horse|frank password|alice password|root password|argon2|` + regexp.QuoteMeta(c.Value))
	if m := secret.FindString(logs.String()); m != "" {
		t.Errorf("log carries %q: %s", m, logs.String())
	}
	if !strings.Contains(logs.String(), "user created") {
		t.Errorf("log %q lacks the admin change", logs.String())
	}
}
