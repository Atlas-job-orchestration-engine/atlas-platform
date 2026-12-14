package io.atlas.platform.runtime;

import io.atlas.platform.contracts.AuthorizedTarget;
import io.atlas.platform.contracts.ContractJson;
import io.atlas.platform.contracts.NativeEventDecoder;
import io.atlas.platform.contracts.NativeEvent;

/** Called only after provider transport authentication and the adapter's source and provenance checks. */
public final class NativeEventIngress {
    public enum Decision { STAGED, DUPLICATE, QUARANTINED }

    private final WorkerLedger ledger;

    private final NativeEventDecoder decoder;

    NativeEventIngress(WorkerLedger ledger, NativeEventDecoder decoder) {
        this.ledger = ledger;
        this.decoder = decoder;
    }

    public Decision accept(AuthorizedTarget target, String authenticatedSource, NativeEvent event) {
        if (decoder == null || decoder.source(target).filter(authenticatedSource::equals).isEmpty()) {
            reject(authenticatedSource, ContractJson.fingerprint(ContractJson.mapper(),
                    ContractJson.mapper().valueToTree(event)));
            return Decision.QUARANTINED;
        }
        return ledger.stageEvent(target, authenticatedSource, event);
    }

    public void reject(String authenticatedSource, String digest) {
        ledger.quarantineNative(authenticatedSource, digest, "INVALID_EVENT_PROVENANCE_OR_FORMAT");
    }
}
