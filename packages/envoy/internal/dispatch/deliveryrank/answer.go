package deliveryrank

// BandEntries gives the two ordered parts of a non-empty band.
type BandEntries struct {
	Band     Band     `json:"band" enum:"P0,P1,P2,P3,none,all"`
	Returned []string `json:"returned" nullable:"false"`
	Starting []string `json:"starting" nullable:"false"`
}

// Holder says whether the first waiting key ranks above an issue holding a slot.
type Holder struct {
	Issue      string `json:"issue"`
	BelowFirst bool   `json:"below_first"`
}

// ReadSet records the sequences read for visible issues and project settings.
type ReadSet struct {
	Issues   map[string]int64 `json:"issues" nullable:"false"`
	Projects map[string]int64 `json:"projects" nullable:"false"`
}

// Answer holds the rank decision or an unread result, never both. First is "" when no key
// waits for a slot.
type Answer struct {
	Project      string
	Setting      Setting
	Bands        []BandEntries
	First        string
	Holders      []Holder
	ReadSet      ReadSet
	HiddenInputs bool
	Unread       *Unread
}

// BuildAnswer assembles the parts for the exact project and key lists of a load, under the
// setting the load read. waiting is the keys of returned and starting that wait for a slot.
// First is the first of them in the resulting line, and a holder is below it only when First's
// effective rank is Above the holder's. The answer grows with the request: one entry per key.
func BuildAnswer(project string, returned, starting, holding, waiting []string, loaded Loaded) Answer {
	if loaded.Unread != nil {
		return Answer{Project: project, Unread: loaded.Unread}
	}
	setting := loaded.Setting
	answer := Answer{
		Project: project, Setting: setting, Bands: []BandEntries{},
		Holders: make([]Holder, 0, len(holding)),
		ReadSet: loaded.readSet, HiddenInputs: loaded.hiddenInputs,
	}
	var buckets [len(orderedBands)]struct {
		returned []string
		starting []Candidate
	}
	for _, key := range returned {
		index := bandIndex(setting, loaded.candidates[key].Effective)
		buckets[index].returned = append(buckets[index].returned, key)
	}
	for _, key := range starting {
		candidate := loaded.candidates[key]
		index := bandIndex(setting, candidate.Effective)
		buckets[index].starting = append(buckets[index].starting, candidate)
	}
	for i, label := range orderedBands {
		bucket := buckets[i]
		if len(bucket.returned)+len(bucket.starting) == 0 {
			continue
		}
		if bucket.returned == nil {
			bucket.returned = []string{}
		}
		answer.Bands = append(answer.Bands, BandEntries{
			Band: label, Returned: bucket.returned, Starting: StartOrder(bucket.starting),
		})
	}
	answer.First = firstWaiting(answer.Bands, waiting)
	for _, key := range holding {
		below := answer.First != "" && Above(loaded.candidates[answer.First].Effective, loaded.candidates[key].Effective)
		answer.Holders = append(answer.Holders, Holder{Issue: key, BelowFirst: below})
	}
	return answer
}

// firstWaiting is the first key of waiting in the line: band by band, each band's returned keys
// and then its starting keys.
func firstWaiting(bands []BandEntries, waiting []string) string {
	if len(waiting) == 0 {
		return ""
	}
	waits := make(map[string]struct{}, len(waiting))
	for _, key := range waiting {
		waits[key] = struct{}{}
	}
	for _, band := range bands {
		for _, part := range [2][]string{band.Returned, band.Starting} {
			for _, key := range part {
				if _, found := waits[key]; found {
					return key
				}
			}
		}
	}
	return ""
}
