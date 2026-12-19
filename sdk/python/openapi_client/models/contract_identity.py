# coding: utf-8

"""
    Soroban Pulse API

    Indexes Soroban smart contract events on the Stellar network.

    The version of the OpenAPI document: 1.0.0
    Network-aware contract identity model (Issue #1782).
"""  # noqa: E501


from __future__ import annotations
import pprint
import re  # noqa: F401
import json

from pydantic import BaseModel, ConfigDict, StrictStr
from typing import Any, ClassVar, Dict, List, Optional, Set
from typing_extensions import Self
from pydantic_core import to_jsonable_python


class ContractIdentity(BaseModel):
    """
    Canonical network-aware contract identity preventing cross-network collisions.
    """  # noqa: E501
    contract_id: StrictStr
    network: StrictStr
    qualified_id: StrictStr
    network_passphrase_hash: Optional[StrictStr] = None
    __properties: ClassVar[List[str]] = [
        "contract_id",
        "network",
        "qualified_id",
        "network_passphrase_hash",
    ]

    model_config = ConfigDict(
        validate_by_name=True,
        validate_by_alias=True,
        validate_assignment=True,
        protected_namespaces=(),
    )

    def to_str(self) -> str:
        """Returns the string representation of the model using alias"""
        return pprint.pformat(self.model_dump(by_alias=True))

    def to_json(self) -> str:
        """Returns the JSON representation of the model using alias"""
        return json.dumps(to_jsonable_python(self.to_dict()))

    @classmethod
    def from_json(cls, json_str: str) -> Optional[Self]:
        """Create an instance of ContractIdentity from a JSON string"""
        return cls.from_dict(json.loads(json_str))

    def to_dict(self) -> Dict[str, Any]:
        """Return the dictionary representation of the model using alias."""
        excluded_fields: Set[str] = set([])
        _dict = self.model_dump(
            by_alias=True,
            exclude=excluded_fields,
            exclude_none=True,
        )
        return _dict

    @classmethod
    def from_dict(cls, obj: Optional[Dict[str, Any]]) -> Optional[Self]:
        """Create an instance of ContractIdentity from a dict"""
        if obj is None:
            return None

        if not isinstance(obj, dict):
            return cls.model_validate(obj)

        _obj = cls.model_validate({
            "contract_id": obj.get("contract_id"),
            "network": obj.get("network"),
            "qualified_id": obj.get("qualified_id"),
            "network_passphrase_hash": obj.get("network_passphrase_hash"),
        })
        return _obj

    @classmethod
    def build(
        cls,
        network: str,
        contract_id: str,
        network_passphrase_hash: Optional[str] = None,
    ) -> "ContractIdentity":
        """Construct a canonical network-aware ContractIdentity."""
        norm_net = network.strip().lower()
        norm_id = contract_id.strip().upper()
        return cls(
            contract_id=norm_id,
            network=norm_net,
            qualified_id=f"{norm_net}:{norm_id}",
            network_passphrase_hash=(
                network_passphrase_hash.strip().lower()
                if network_passphrase_hash
                else None
            ),
        )
