const fs = require("fs");
const path = require("path");
const hre = require("hardhat");

async function main() {
  const Anchor = await hre.ethers.getContractFactory("Anchor");
  const anchor = await Anchor.deploy();
  await anchor.waitForDeployment();

  const address = await anchor.getAddress();
  const { abi } = await hre.artifacts.readArtifact("Anchor");

  // The gateway and the tamper test read this file to find the contract.
  const out = path.resolve(__dirname, "..", "besu", "contract.json");
  fs.writeFileSync(
    out,
    JSON.stringify({ address, abi, network: hre.network.name }, null, 2)
  );

  console.log(`Anchor deployed at ${address}`);
  console.log(`Wrote ${out}`);
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
