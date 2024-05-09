package lib

import "github.com/pion/webrtc/v3"

//Find IP addresses using Google's STUN servers

func FindIP() ([]string, error) {
	config := webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{
			{
				URLs: []string{"stun:stun.l.google.com:19302"},
			},
		},
	}
	//Create a new PeerConnection
	peerConnection, err := webrtc.NewPeerConnection(config)

	var address []string

	if err != nil {
		return address, err
	}

	/* Checks if ICE candidate is of type Server reflexive.
	if so, its address is added to the address slice
	*/
	peerConnection.OnICECandidate(func(i *webrtc.ICECandidate) {
		if i != nil {
			if i.Typ == webrtc.ICECandidateTypeSrflx {
				address = append(address, i.Address)
			}
		}
	})

	gatherDone := webrtc.GatheringCompletePromise(peerConnection)

	offer, err := peerConnection.CreateOffer(nil)
	if err != nil {
		return address, err
	}

	// Call the STUN server
	err = peerConnection.SetLocalDescription(offer)
	if err != nil {
		return address, err
	}

	// Wait for receiving all the ICE Candidates
	<-gatherDone
	return address, err
}
