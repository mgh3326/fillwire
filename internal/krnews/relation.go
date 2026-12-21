package krnews

import (
	"reflect"
	"time"
)

type storedArticle struct {
	ID                 int64
	URL                string
	Title              string
	Source             *string
	Summary            *string
	PublishedAtRaw     *string
	PublishedAt        *time.Time
	PublishedPrecision *string
	PublishedAtReason  *string
	ProviderArticleID  *string
	FeedSource         *string
}

type articleChange struct {
	column string
	value  any
}

type articleRelationMode uint8

const (
	relationLookup articleRelationMode = iota
	relationMerge
	relationCompare
)

type articleRelation struct {
	matches         bool
	changes         []articleChange
	differences     []string
	revisionChanged bool
}

// relateArticle owns the stored-row to observation relationship used by
// canonical lookup, upsert merging, and offline comparison.
func relateArticle(stored, observed storedArticle, mode articleRelationMode) articleRelation {
	storedCanonical, _, storedErr := CanonicalURL(stored.URL)
	observedCanonical, _, observedErr := CanonicalURL(observed.URL)
	if storedErr != nil || observedErr != nil || storedCanonical != observedCanonical {
		return articleRelation{}
	}

	relation := articleRelation{matches: true}
	if mode == relationLookup {
		return relation
	}
	if mode == relationCompare {
		relation.differences = articleDifferences(stored, observed)
		return relation
	}

	appendChange := func(column string, old, next any, content bool) {
		if sameArticleValue(column, old, next) {
			return
		}
		relation.changes = append(relation.changes, articleChange{column: column, value: next})
		if content {
			relation.revisionChanged = true
		}
	}

	if observed.Title != "" {
		appendChange("title", stored.Title, observed.Title, true)
	}
	if observed.Source != nil {
		appendChange("source", stored.Source, observed.Source, true)
	}
	if observed.Summary != nil {
		appendChange("summary", stored.Summary, observed.Summary, true)
	}

	storedRank := precisionRank(stored.PublishedPrecision)
	observedRank := precisionRank(observed.PublishedPrecision)
	if observedRank > storedRank {
		if observed.PublishedAtRaw != nil {
			appendChange("published_at_raw", stored.PublishedAtRaw, observed.PublishedAtRaw, true)
		}
		if observed.PublishedAt != nil {
			appendChange("published_at", stored.PublishedAt, observed.PublishedAt, true)
		}
		if observed.PublishedPrecision != nil {
			appendChange("published_precision", stored.PublishedPrecision, observed.PublishedPrecision, true)
		}
		var nextReason any
		if observed.PublishedAtReason != nil {
			nextReason = observed.PublishedAtReason
		}
		appendChange("published_at_reason", stored.PublishedAtReason, nextReason, true)
		if observed.FeedSource != nil && *observed.FeedSource == AggregateFeedSource && observed.PublishedPrecision != nil && *observed.PublishedPrecision == "second" && observed.PublishedAt != nil {
			appendChange("feed_source", stored.FeedSource, observed.FeedSource, false)
		}
	} else {
		if stored.PublishedAtRaw == nil && observed.PublishedAtRaw != nil {
			appendChange("published_at_raw", nil, observed.PublishedAtRaw, true)
		}
		if stored.PublishedAt == nil && observed.PublishedAt != nil {
			appendChange("published_at", nil, observed.PublishedAt, true)
		}
		if stored.PublishedPrecision == nil && observed.PublishedPrecision != nil {
			appendChange("published_precision", nil, observed.PublishedPrecision, true)
		}
	}

	if observed.ProviderArticleID != nil {
		appendChange("provider_article_id", stored.ProviderArticleID, observed.ProviderArticleID, false)
	}
	return relation
}

func sameArticleValue(column string, a, b any) bool {
	if column == "published_at" {
		left, leftOK := a.(*time.Time)
		right, rightOK := b.(*time.Time)
		return leftOK && rightOK && sameTime(left, right)
	}
	if column == "published_at_reason" {
		left, leftOK := nullableStringValue(a)
		right, rightOK := nullableStringValue(b)
		return leftOK && rightOK && sameNullableString(left, right)
	}
	return reflect.DeepEqual(a, b)
}

func nullableStringValue(value any) (*string, bool) {
	if value == nil {
		return nil, true
	}
	text, ok := value.(*string)
	return text, ok
}

func articleDifferences(a, b storedArticle) []string {
	fields := []string{}
	if a.Title != b.Title {
		fields = append(fields, "title")
	}
	if !sameNullableString(a.Source, b.Source) {
		fields = append(fields, "source")
	}
	if !sameNullableString(a.Summary, b.Summary) {
		fields = append(fields, "summary")
	}
	if !sameNullableString(a.PublishedAtRaw, b.PublishedAtRaw) {
		fields = append(fields, "published_at_raw")
	}
	if !sameTime(a.PublishedAt, b.PublishedAt) {
		fields = append(fields, "published_at")
	}
	if !sameNullableString(a.PublishedPrecision, b.PublishedPrecision) {
		fields = append(fields, "published_precision")
	}
	if !sameNullableString(a.PublishedAtReason, b.PublishedAtReason) {
		fields = append(fields, "published_at_reason")
	}
	if !sameNullableString(a.ProviderArticleID, b.ProviderArticleID) {
		fields = append(fields, "provider_article_id")
	}
	if !sameFeedSource(a.FeedSource, b.FeedSource) {
		fields = append(fields, "feed_source")
	}
	return fields
}

func sameNullableString(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func articleFromObservation(a Article) storedArticle {
	return storedArticle{
		URL: a.URL, Title: a.Title, Source: a.Source, Summary: a.Summary,
		PublishedAtRaw: a.PublishedRaw, PublishedAt: a.PublishedAt,
		PublishedPrecision: a.Precision, PublishedAtReason: a.Reason,
		ProviderArticleID: stringPtrOrNil(a.ProviderArticleID), FeedSource: stringPtrOrNil(a.FeedSource),
	}
}

func stringPtrOrNil(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func applyArticleChanges(stored *storedArticle, changes []articleChange) {
	for _, change := range changes {
		switch change.column {
		case "title":
			stored.Title = change.value.(string)
		case "source":
			stored.Source = change.value.(*string)
		case "summary":
			stored.Summary = change.value.(*string)
		case "published_at_raw":
			stored.PublishedAtRaw = change.value.(*string)
		case "published_at":
			stored.PublishedAt = change.value.(*time.Time)
		case "published_precision":
			stored.PublishedPrecision = change.value.(*string)
		case "published_at_reason":
			stored.PublishedAtReason, _ = change.value.(*string)
		case "provider_article_id":
			stored.ProviderArticleID = change.value.(*string)
		case "feed_source":
			stored.FeedSource = change.value.(*string)
		}
	}
}
