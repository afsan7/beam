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

}
