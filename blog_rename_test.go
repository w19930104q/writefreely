package writefreely

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/writefreely/writefreely/config"
)

func seedRenameBenchmarkPosts(t *testing.T, app *App, collectionID int64, count int) {
	t.Helper()

	tx, err := app.db.Begin()
	require.NoError(t, err)
	defer tx.Rollback()

	stmt, err := tx.Prepare(`INSERT INTO posts
		(id, slug, text_appearance, language, rtl, privacy, owner_id, collection_id, created, updated, view_count, title, content)
		VALUES (?, ?, 'norm', 'en', 0, 0, ?, ?, ?, ?, 0, ?, ?)`)
	require.NoError(t, err)
	defer stmt.Close()

	base := time.Now().UTC().Add(-time.Duration(count) * time.Second)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("b%09d", i)
		slug := fmt.Sprintf("benchmark-%04d", i)
		created := base.Add(time.Duration(i) * time.Second).Format("2006-01-02 15:04:05")
		title := fmt.Sprintf("Benchmark Article %04d", i)
		content := fmt.Sprintf("Benchmark content for article %04d.", i)
		_, err := stmt.Exec(id, slug, 1, collectionID, created, created, title, content)
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())
}

func renameTestRequest(t *testing.T, router http.Handler, method, target string, cookie *http.Cookie, form url.Values) *httptest.ResponseRecorder {
	t.Helper()

	var body *strings.Reader
	if form != nil {
		body = strings.NewReader(form.Encode())
	} else {
		body = strings.NewReader("")
	}
	req := httptest.NewRequest(method, target, body)
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if cookie != nil {
		req.AddCookie(cookie)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func assertRenameRedirect(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantLocation string) {
	t.Helper()
	assert.Equal(t, wantStatus, rec.Code, "response body: %s", rec.Body.String())
	assert.Equal(t, wantLocation, rec.Header().Get("Location"))
}

func TestBlogRenameKeepsRedirectsFeedAndPosts(t *testing.T) {
	app, router := newTemplateTestApp(t, func(cfg *config.Config) { cfg.App.SingleUser = false })
	u, coll, _ := createTemplateTestUser(t, app, "renameowner")

	// The helper creates one post; add 499 more to reach the 500-post case.
	seedRenameBenchmarkPosts(t, app, coll.ID, 499)
	var postCount int
	require.NoError(t, app.db.QueryRow("SELECT COUNT(*) FROM posts WHERE collection_id = ?", coll.ID).Scan(&postCount))
	require.Equal(t, 500, postCount)

	cookie := loginCookie(t, app, u)
	renameForm := func(alias string) url.Values {
		form := url.Values{}
		form.Set("alias", alias)
		return form
	}

	start := time.Now()
	rec := renameTestRequest(t, router, http.MethodPost, "/api/collections/renameowner?web=1", cookie, renameForm("renamed-blog"))
	firstRenameDuration := time.Since(start)
	t.Logf("First rename of 500-post blog took %s", firstRenameDuration)
	require.Less(t, firstRenameDuration, 5*time.Second)
	assertRenameRedirect(t, rec, http.StatusFound, "/me/c/renamed-blog")

	renamedColl, err := app.db.GetCollection("renamed-blog")
	require.NoError(t, err)
	assert.Equal(t, coll.ID, renamedColl.ID, "rename must preserve the stable collection ID")

	renamedUser, err := app.db.GetUserByID(u.ID)
	require.NoError(t, err)
	assert.Equal(t, "renamed-blog", renamedUser.Username)
	assert.Equal(t, "renamed-blog", app.db.GetCollectionRedirect("renameowner"))
	assert.Equal(t, "renamed-blog", app.db.ResolveCollectionRedirect("renameowner"))

	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/renameowner/", nil, nil),
		http.StatusMovedPermanently, "/renamed-blog/")
	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/renameowner", nil, nil),
		http.StatusMovedPermanently, "/renamed-blog/")
	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/renameowner/feed/", nil, nil),
		http.StatusMovedPermanently, "/renamed-blog/feed/")
	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/renameowner/benchmark-0498", nil, nil),
		http.StatusMovedPermanently, "/renamed-blog/benchmark-0498")

	feed := renameTestRequest(t, router, http.MethodGet, "/renamed-blog/feed/", nil, nil)
	require.Equal(t, http.StatusOK, feed.Code, feed.Body.String())
	feedBody := feed.Body.String()
	assert.Contains(t, feedBody, "<link>http://localhost:8080/renamed-blog/benchmark-0498</link>")
	assert.Contains(t, feedBody, "Benchmark Article 0498")

	// A second rename must compact the oldest history directly to the latest name.
	start = time.Now()
	rec = renameTestRequest(t, router, http.MethodPost, "/api/collections/renamed-blog?web=1", cookie, renameForm("latest-blog"))
	secondRenameDuration := time.Since(start)
	t.Logf("Second rename took %s", secondRenameDuration)
	require.Less(t, secondRenameDuration, 5*time.Second)
	assertRenameRedirect(t, rec, http.StatusFound, "/me/c/latest-blog")

	assert.Equal(t, "latest-blog", app.db.ResolveCollectionRedirect("renameowner"))
	assert.Equal(t, "latest-blog", app.db.ResolveCollectionRedirect("renamed-blog"))

	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/renameowner/", nil, nil),
		http.StatusMovedPermanently, "/latest-blog/")
	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/renameowner", nil, nil),
		http.StatusMovedPermanently, "/latest-blog/")
	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/renameowner/feed/", nil, nil),
		http.StatusMovedPermanently, "/latest-blog/feed/")
	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/renameowner/benchmark-0498", nil, nil),
		http.StatusMovedPermanently, "/latest-blog/benchmark-0498")
	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/renamed-blog/", nil, nil),
		http.StatusMovedPermanently, "/latest-blog/")
	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/renamed-blog", nil, nil),
		http.StatusMovedPermanently, "/latest-blog/")
	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/renamed-blog/feed/", nil, nil),
		http.StatusMovedPermanently, "/latest-blog/feed/")

	latestFeed := renameTestRequest(t, router, http.MethodGet, "/latest-blog/feed/", nil, nil)
	require.Equal(t, http.StatusOK, latestFeed.Code, latestFeed.Body.String())
	latestFeedBody := latestFeed.Body.String()
	assert.Contains(t, latestFeedBody, "<link>http://localhost:8080/latest-blog/benchmark-0498</link>")
	assert.NotContains(t, latestFeedBody, "http://localhost:8080/renamed-blog/")

	require.NoError(t, app.db.QueryRow("SELECT COUNT(*) FROM posts WHERE collection_id = ?", coll.ID).Scan(&postCount))
	assert.Equal(t, 500, postCount)
}

func TestBlogRenameConcurrentPublishedPostRemainsOnNewBlog(t *testing.T) {
	app, router := newTemplateTestApp(t, func(cfg *config.Config) { cfg.App.SingleUser = false })
	u, coll, _ := createTemplateTestUser(t, app, "concurrentowner")
	seedRenameBenchmarkPosts(t, app, coll.ID, 499)
	cookie := loginCookie(t, app, u)

	var wg sync.WaitGroup
	var renameCode int
	var renameBody string
	var postErr error
	wg.Add(2)

	go func() {
		defer wg.Done()
		form := url.Values{}
		form.Set("alias", "concurrent-blog")
		rec := renameTestRequest(t, router, http.MethodPost, "/api/collections/concurrentowner?web=1", cookie, form)
		renameCode = rec.Code
		renameBody = rec.Body.String()
	}()

	go func() {
		defer wg.Done()
		title := "Published During Rename"
		content := "This article was inserted while the blog address changed."
		_, postErr = app.db.CreatePost(u.ID, coll.ID, &SubmittedPost{Title: &title, Content: &content})
	}()

	wg.Wait()
	require.NoError(t, postErr)
	require.Equal(t, http.StatusFound, renameCode, "rename response: %s", renameBody)

	var collectionID int64
	err := app.db.QueryRow("SELECT collection_id FROM posts WHERE slug = ?", "published-during-rename").Scan(&collectionID)
	require.NoError(t, err)
	assert.Equal(t, coll.ID, collectionID)

	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/concurrentowner/published-during-rename", nil, nil),
		http.StatusMovedPermanently, "/concurrent-blog/published-during-rename")
	postPage := renameTestRequest(t, router, http.MethodGet, "/concurrent-blog/published-during-rename", nil, nil)
	require.Equal(t, http.StatusOK, postPage.Code, postPage.Body.String())
	assert.Contains(t, postPage.Body.String(), "Published During Rename")

	var count int
	require.NoError(t, app.db.QueryRow("SELECT COUNT(*) FROM posts WHERE collection_id = ?", coll.ID).Scan(&count))
	assert.Equal(t, 501, count)
}

func TestAccountSettingsUsernameRenameCompactsChain(t *testing.T) {
	app, router := newTemplateTestApp(t, func(cfg *config.Config) { cfg.App.SingleUser = false })
	u, coll, _ := createTemplateTestUser(t, app, "accountold")

	require.NoError(t, app.db.ChangeSettings(app, u, &userSettings{Username: "accountnew"}))
	assert.Equal(t, "accountnew", u.Username)
	require.NoError(t, app.db.ChangeSettings(app, u, &userSettings{Username: "accountlatest"}))
	assert.Equal(t, "accountlatest", u.Username)

	assert.Equal(t, "accountlatest", app.db.ResolveCollectionRedirect("accountold"))
	assert.Equal(t, "accountlatest", app.db.ResolveCollectionRedirect("accountnew"))
	assert.Equal(t, int64(1), coll.ID)

	assertRenameRedirect(t,
		renameTestRequest(t, router, http.MethodGet, "/accountold/feed/", nil, nil),
		http.StatusMovedPermanently, "/accountlatest/feed/")
	feed := renameTestRequest(t, router, http.MethodGet, "/accountlatest/feed/", nil, nil)
	require.Equal(t, http.StatusOK, feed.Code, feed.Body.String())
	assert.Contains(t, feed.Body.String(), "<link>http://localhost:8080/accountlatest/</link>")
	postPage := renameTestRequest(t, router, http.MethodGet, "/accountlatest/hello-world", nil, nil)
	require.Equal(t, http.StatusOK, postPage.Code, postPage.Body.String())
	assert.Contains(t, postPage.Body.String(), "Hello World")

	var count int
	require.NoError(t, app.db.QueryRow("SELECT COUNT(*) FROM posts WHERE collection_id = ?", coll.ID).Scan(&count))
	assert.Equal(t, 1, count)
}

func TestCollectionRedirectResolutionHandlesChainsAndCycles(t *testing.T) {
	app, _ := newTemplateTestApp(t, nil)
	_, _, _ = createTemplateTestUser(t, app, "chainowner")

	_, err := app.db.Exec("INSERT INTO collectionredirects (prev_alias, new_alias) VALUES (?, ?)", "old-a", "old-b")
	require.NoError(t, err)
	_, err = app.db.Exec("INSERT INTO collectionredirects (prev_alias, new_alias) VALUES (?, ?)", "old-b", "chainowner")
	require.NoError(t, err)
	assert.Equal(t, "chainowner", app.db.ResolveCollectionRedirect("old-a"))
	assert.Equal(t, "chainowner", app.db.ResolveExistingCollectionRedirect("old-a"))

	_, err = app.db.Exec("INSERT INTO collectionredirects (prev_alias, new_alias) VALUES (?, ?)", "cycle-a", "cycle-b")
	require.NoError(t, err)
	_, err = app.db.Exec("INSERT INTO collectionredirects (prev_alias, new_alias) VALUES (?, ?)", "cycle-b", "cycle-a")
	require.NoError(t, err)
	assert.Equal(t, "", app.db.ResolveCollectionRedirect("cycle-a"))
}
