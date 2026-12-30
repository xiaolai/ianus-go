package activity_test

import (
	"testing"

	"github.com/xiaolai/ianus-go/pkg/activity"
)

func TestQuotaAndAccountStatusKinds(t *testing.T) {
	if activity.KindQuotaObserved != "quota.observed" {
		t.Fatalf("KindQuotaObserved = %q, want quota.observed", activity.KindQuotaObserved)
	}
	if activity.KindAccountStatus != "account.status" {
		t.Fatalf("KindAccountStatus = %q, want account.status", activity.KindAccountStatus)
	}

	l0Only := activity.Filter{MaxLevel: activity.LevelL0}
	l1Filter := activity.Filter{
		AccountID: "acct-1",
		MaxLevel:  activity.LevelL1,
		Kinds:     []activity.Kind{activity.KindQuotaObserved, activity.KindAccountStatus},
	}

	qEnv := activity.Envelope{
		AccountID: "acct-1",
		Provider:  "codex",
		Level:     activity.LevelL1,
		Kind:      activity.KindQuotaObserved,
	}
	aEnv := activity.Envelope{
		AccountID: "acct-1",
		Provider:  "codex",
		Level:     activity.LevelL1,
		Kind:      activity.KindAccountStatus,
	}

	if l0Only.Match(qEnv) || l0Only.Match(aEnv) {
		t.Fatal("expected L0 filter to exclude LevelL1 quota/account status kinds")
	}
	if !l1Filter.Match(qEnv) || !l1Filter.Match(aEnv) {
		t.Fatal("expected L1 filter to match KindQuotaObserved and KindAccountStatus")
	}
}
