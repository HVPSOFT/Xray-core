package wireguard

import (
	"encoding/base64"
	"encoding/hex"

	"github.com/fxamacker/cbor/v2"
	"github.com/hvpdev/wgobfgo"
	"github.com/xtls/xray-core/common/errors"
	"golang.zx2c4.com/wireguard/conn"
	"golang.zx2c4.com/wireguard/device"
)

func wrapObfBind(bind conn.Bind, conf *DeviceConfig) (conn.Bind, error) {
	if conf.Obfp == "" {
		return bind, nil
	}

	blob, err := base64.StdEncoding.DecodeString(conf.Obfp)
	if err != nil {
		return nil, errors.New(`failed to decode "obfp"`).Base(err)
	}
	var params wgobfgo.ObfParams
	if err = cbor.Unmarshal(blob, &params); err != nil {
		return nil, errors.New(`failed to parse "obfp"`).Base(err)
	}

	key, isPrivate := conf.SecretKey, true
	if conf.IsClient {
		if len(conf.Peers) != 1 {
			return nil, errors.New(`"obfp" requires exactly one peer, got `, len(conf.Peers))
		}
		key, isPrivate = conf.Peers[0].PublicKey, false
	}
	raw, err := hex.DecodeString(key)
	if err != nil {
		return nil, errors.New("failed to decode the WireGuard key").Base(err)
	}
	if len(raw) != 32 {
		return nil, errors.New("WireGuard key must be 32 bytes, got ", len(raw))
	}

	wgobfgo.SetObfParams(&params, device.NewLogger(device.LogLevelVerbose, "obf: "))
	obfKey := wgobfgo.ObfKeyFromWgKeyStr(base64.StdEncoding.EncodeToString(raw), isPrivate)
	return wgobfgo.NewObfBind(obfKey, bind), nil
}
