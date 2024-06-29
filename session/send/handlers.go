package send

import (
	"fmt"

	"github.com/pion/webrtc/v3"
)

// Handle webrtc state change
func (s *Session) handleState() {
	s.PeerConnection.OnICEConnectionStateChange(func(state webrtc.ICEConnectionState) {
		if state != webrtc.ICEConnectionStateClosed {
			fmt.Printf("\nIce Connection State has changed %s\n", state.String())
		}
		if state == webrtc.ICEConnectionStateFailed {
			s.done <- struct{}{}
		}
	})
}
