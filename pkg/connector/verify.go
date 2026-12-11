package connector

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto/backup"
	"maunium.net/go/mautrix/crypto/ssss"
	"maunium.net/go/mautrix/event"
)

var errWrongRecoveryKey = errors.New("that is not this account's recovery key")

// hasRecoveryKey: the account keeps its keys behind a recovery key, so there is one to ask for.
func (mc *MatrixClient) hasRecoveryKey(ctx context.Context) (bool, error) {
	if _, err := mc.remote(); err != nil {
		return false, err
	}
	_, _, err := mc.crypto.Machine().SSSS.GetDefaultKeyData(ctx)
	if errors.Is(err, ssss.ErrNoDefaultKeyID) || errors.Is(err, mautrix.MNotFound) {
		return false, nil
	}
	return err == nil, err
}

// verify signs the bridge's device with the account's own keys and fetches the keys of its old messages from the
// key backup. The recovery key (or the passphrase it was made from) is used once and kept nowhere.
// verified says whether the device is verified now; it can be while the backup failed.
func (mc *MatrixClient) verify(ctx context.Context, given string) (verified bool, err error) {
	if _, err = mc.remote(); err != nil {
		return false, err
	}
	mach := mc.crypto.Machine()
	keyID, data, err := mach.SSSS.GetDefaultKeyData(ctx)
	if err != nil {
		return false, fmt.Errorf("the account's key storage could not be read: %s", errorText(err))
	}
	key, err := data.VerifyRecoveryKey(keyID, given)
	if err != nil && !errors.Is(err, ssss.ErrUnverifiableKey) {
		if data.Passphrase == nil {
			return false, errWrongRecoveryKey
		}
		if key, err = data.VerifyPassphrase(keyID, given); err != nil {
			return false, errWrongRecoveryKey
		}
	}
	if err = mach.FetchCrossSigningKeysFromSSSS(ctx, key); errors.Is(err, ssss.ErrKeyDataMACMismatch) {
		return false, errWrongRecoveryKey
	} else if err != nil {
		return false, fmt.Errorf("the account's signing keys could not be read: %s", errorText(err))
	}
	if err = mach.SignOwnDevice(ctx, mach.OwnIdentity()); err != nil {
		return false, fmt.Errorf("the device could not be signed: %s", errorText(err))
	}
	if err = mach.SignOwnMasterKey(ctx); err != nil {
		return true, fmt.Errorf("the account's key could not be signed by the device: %s", errorText(err))
	}
	raw, err := mach.SSSS.GetDecryptedAccountData(ctx, event.AccountDataMegolmBackupKey, key)
	if errors.Is(err, mautrix.MNotFound) {
		return true, errors.New("the account has no key backup, so old encrypted messages cannot be read")
	} else if err != nil {
		return true, fmt.Errorf("the key backup could not be opened: %s", errorText(err))
	}
	backupKey, err := backup.MegolmBackupKeyFromBytes(raw)
	if err == nil {
		_, err = mach.DownloadAndStoreLatestKeyBackup(ctx, backupKey)
	}
	if err != nil {
		return true, fmt.Errorf("the key backup could not be fetched, so old encrypted messages cannot be read: %s", errorText(err))
	}
	return true, nil
}

// cleanRecoveryKey drops what a copy brings along.
func cleanRecoveryKey(given string) string { return strings.Trim(strings.TrimSpace(given), "`\"'") }
