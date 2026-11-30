package security

import (
	"fmt"
	"strings"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// PairRoom returns the deterministic child-room name and the local PAKE role
// for a pair. The smaller peer ID is always PAKE initiator; the larger ID is
// responder, so both endpoints derive the same room name and opposite roles.
func PairRoom(roomID, localPeerID, remotePeerID string) (string, protocol.HandshakeRole, error) {
	if roomID == "" || strings.Contains(roomID, "#") || localPeerID == "" || remotePeerID == "" || strings.ContainsAny(localPeerID, "#-") || strings.ContainsAny(remotePeerID, "#-") || localPeerID == remotePeerID {
		return "", 0, fmt.Errorf("security: invalid peer-pair identity: %w", protocol.ErrInvalidMessage)
	}
	if localPeerID < remotePeerID {
		return roomID + "#" + localPeerID + "-" + remotePeerID, protocol.HandshakeInitiator, nil
	}
	return roomID + "#" + remotePeerID + "-" + localPeerID, protocol.HandshakeResponder, nil
}
