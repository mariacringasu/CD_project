// CommonJS on purpose: Hardhat 2 does not support an ESM config file.
require("@nomicfoundation/hardhat-ethers");

const DEPLOYER_PRIVATE_KEY =
  process.env.DEPLOYER_PRIVATE_KEY ||
  "0xc888c9ce79edd16e22167171566a40a8463a01170fc8406a992e64515f1d0528";

module.exports = {
  solidity: {
    version: "0.8.20",
    settings: { optimizer: { enabled: true, runs: 200 } },
  },
  networks: {
    // Permissioned QBFT devnet: gas is free, so gasPrice is pinned to 0.
    besu: {
      url: process.env.BESU_RPC_URL || "http://127.0.0.1:8545",
      chainId: 1337,
      accounts: [DEPLOYER_PRIVATE_KEY],
      gasPrice: 0,
    },
  },
};
