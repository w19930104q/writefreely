package writefreely

import (
	"testing"

	"github.com/writeas/web-core/activitystreams"
)

var actorTestTable = []struct {
	Name string
	Resp []byte
}{
	{
		"Context as a string",
		[]byte(`{"@context":"https://www.w3.org/ns/activitystreams"}`),
	},
	{
		"Context as a list",
		[]byte(`{"@context":["one string", "two strings"]}`),
	},
}

func TestUnmarshalActor(t *testing.T) {
	for _, tc := range actorTestTable {
		actor := activitystreams.Person{}
		err := unmarshalActor(tc.Resp, &actor)
		if err != nil {
			t.Errorf("%s failed with error %s", tc.Name, err)
		}
	}
}

func TestPostDeliveryActivityIDs(t *testing.T) {
	obj := activitystreams.NewArticleObject()
	obj.ID = "https://example.com/api/posts/abc123"

	create := newPostDeliveryActivity(obj, false)
	update := newPostDeliveryActivity(obj, true)

	if create.Type != "Create" {
		t.Fatalf("expected Create activity, got %q", create.Type)
	}
	if update.Type != "Update" {
		t.Fatalf("expected Update activity, got %q", update.Type)
	}

	// Activity IRIs must be unique per action and distinct from the object.
	wantCreate := obj.ID + "#Create"
	wantUpdate := obj.ID + "#Update"
	if create.ID != wantCreate {
		t.Fatalf("Create ID = %q, want %q", create.ID, wantCreate)
	}
	if update.ID != wantUpdate {
		t.Fatalf("Update ID = %q, want %q", update.ID, wantUpdate)
	}
	if create.ID == update.ID || create.ID == obj.ID || update.ID == obj.ID {
		t.Fatal("Create/Update activity IDs and object ID must all differ")
	}

	// The embedded object keeps its stable ID so redelivery is idempotent
	// and Updates refresh the same remote post instead of duplicating it.
	if create.Object == nil || create.Object.ID != obj.ID {
		t.Fatal("Create activity must carry the stable object ID")
	}
	if update.Object == nil || update.Object.ID != obj.ID {
		t.Fatal("Update activity must carry the stable object ID")
	}

	// Rebuilding the Create for a redelivery yields the same activity ID,
	// which keeps repeated publication idempotent.
	redelivered := newPostDeliveryActivity(obj, false)
	if redelivered.ID != create.ID {
		t.Fatalf("redelivered Create ID = %q, want %q", redelivered.ID, create.ID)
	}

	// Delete uses its own distinct fragment as well.
	deleteActivity := activitystreams.NewDeleteActivity(obj)
	deleteActivity.ID += "#Delete"
	if deleteActivity.ID == create.ID || deleteActivity.ID == update.ID || deleteActivity.ID == obj.ID {
		t.Fatal("Delete activity ID must be distinct from Create, Update and object IDs")
	}
}
