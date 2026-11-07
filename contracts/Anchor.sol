// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

/// @title Anchor
/// @notice Stores Merkle roots of batches of signed IoT telemetry.
/// The chain is an integrity anchor, not a database: the records themselves
/// stay in InfluxDB and are proven against these roots.
contract Anchor {
    event Anchored(bytes32 indexed root, uint32 count, uint64 timestamp);

    /// count and timestamp share one storage slot, so an anchor costs two
    /// slots rather than three.
    struct Record {
        bytes32 root;
        uint32 count;
        uint64 timestamp;
    }

    Record[] public records;

    /// @param root  Merkle root of the batch
    /// @param count number of leaves under that root
    /// @param ts    batch close time, milliseconds since the epoch
    function anchor(bytes32 root, uint32 count, uint64 ts) external {
        records.push(Record(root, count, ts));
        emit Anchored(root, count, ts);
    }

    function getRecordCount() external view returns (uint256) {
        return records.length;
    }
}
