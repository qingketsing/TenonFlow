package enterprise

import (
	"errors"
	"fmt"
	"strings"
)

// PublishedData identifies a final region/path and a frozen, immutable manifest.
type PublishedData struct {
	DestinationRef string `json:"destinationRef"`
	ManifestRef    string `json:"manifestRef"`
}

func (d PublishedData) validate() error {
	if strings.TrimSpace(d.DestinationRef) == "" || strings.TrimSpace(d.ManifestRef) == "" {
		return errors.New("需要正式发布位置和不可变的清单引用")
	}
	return nil
}

type GroupsCopyRequest struct {
	SourceRef string        `json:"sourceRef"`
	Data      PublishedData `json:"data"`
}

func (r GroupsCopyRequest) validate() error {
	if strings.TrimSpace(r.SourceRef) == "" {
		return errors.New("Groups Copy 需要 sourceRef")
	}
	return r.Data.validate()
}

type GroupsCopyEvidence struct {
	JobID            string        `json:"jobID"`
	Stage            string        `json:"stage"`
	SourceRef        string        `json:"sourceRef"`
	Published        PublishedData `json:"published"`
	ManifestVerified bool          `json:"manifestVerified"`
}

func (e *GroupsCopyEvidence) verify(r GroupsCopyRequest) error {
	if strings.TrimSpace(e.JobID) == "" || e.Stage != "published" {
		return fmt.Errorf("Groups Copy 尚无正式发布回执，jobID=%q stage=%q", e.JobID, e.Stage)
	}
	if e.SourceRef != r.SourceRef || e.Published != r.Data || !e.ManifestVerified {
		return errors.New("正式发布位置、源或冻结清单核验不符")
	}
	return nil
}
