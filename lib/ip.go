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

}
