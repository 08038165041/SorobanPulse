/* tslint:disable */
/* eslint-disable */
/**
 * Soroban Pulse API
 * Indexes Soroban smart contract events on the Stellar network.
 *
 * The version of the OpenAPI document: 1.0.0
 *
 * Network-aware contract identity model (Issue #1782).
 */

/**
 * Canonical network-aware contract identity preventing cross-network collisions.
 * @export
 * @interface ContractIdentity
 */
export interface ContractIdentity {
    /**
     * Canonical 56-character Stellar contract strkey (`C...`).
     * @type {string}
     * @memberof ContractIdentity
     */
    contractId: string;
    /**
     * Normalized Stellar network identifier (e.g. `mainnet`, `testnet`, `futurenet`, or `unknown`).
     * @type {string}
     * @memberof ContractIdentity
     */
    network: string;
    /**
     * Canonical composite identifier formatted as `<network>:<contract_id>`.
     * @type {string}
     * @memberof ContractIdentity
     */
    qualifiedId: string;
    /**
     * Optional 64-character hex SHA-256 hash of the Stellar network passphrase.
     * @type {string}
     * @memberof ContractIdentity
     */
    networkPassphraseHash?: string;
}

/**
 * Check if a given object implements the ContractIdentity interface.
 */
export function instanceOfContractIdentity(value: object): value is ContractIdentity {
    if (!('contractId' in value) || value['contractId'] === undefined) return false;
    if (!('network' in value) || value['network'] === undefined) return false;
    if (!('qualifiedId' in value) || value['qualifiedId'] === undefined) return false;
    return true;
}

export function ContractIdentityFromJSON(json: any): ContractIdentity {
    return ContractIdentityFromJSONTyped(json, false);
}

export function ContractIdentityFromJSONTyped(json: any, _ignoreDiscriminator: boolean): ContractIdentity {
    if (json == null) {
        return json;
    }
    return {
        'contractId': json['contract_id'],
        'network': json['network'],
        'qualifiedId': json['qualified_id'],
        'networkPassphraseHash': json['network_passphrase_hash'] == null ? undefined : json['network_passphrase_hash'],
    };
}

export function ContractIdentityToJSON(json: any): any {
    return ContractIdentityToJSONTyped(json, false);
}

export function ContractIdentityToJSONTyped(value?: ContractIdentity | null, _ignoreDiscriminator: boolean = false): any {
    if (value == null) {
        return value;
    }
    return {
        'contract_id': value['contractId'],
        'network': value['network'],
        'qualified_id': value['qualifiedId'],
        'network_passphrase_hash': value['networkPassphraseHash'],
    };
}

/**
 * Construct a canonical network-aware ContractIdentity from network and contract ID.
 */
export function createContractIdentity(network: string, contractId: string, networkPassphraseHash?: string): ContractIdentity {
    const normNet = network.trim().toLowerCase();
    const normId = contractId.trim().toUpperCase();
    return {
        contractId: normId,
        network: normNet,
        qualifiedId: `${normNet}:${normId}`,
        ...(networkPassphraseHash ? { networkPassphraseHash: networkPassphraseHash.trim().toLowerCase() } : {}),
    };
}
