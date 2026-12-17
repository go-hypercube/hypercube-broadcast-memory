package memory

// queuedEvent owns a complete canonical encoding charged against session bytes.
type queuedEvent struct {
	// channel permits exact removal without decoding private payloads.
	channel string
	// raw is independently owned and never exposed as mutable storage.
	raw []byte
}

// discardChannels removes queued events for unsubscribed channels under gate.
func (s *subscription) discardChannels(removed map[string]bool) {
	kept := s.queue[:0]
	for _, q := range s.queue {
		if removed[q.channel] {
			s.bytes -= len(q.raw)
		} else {
			kept = append(kept, q)
		}
	}
	clear(s.queue[len(kept):])
	s.queue = kept
	if len(s.queue) == 0 {
		s.queue = nil
	}
}
