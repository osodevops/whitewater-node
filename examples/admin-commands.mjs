import { WhitewaterClient } from "../dist/index.js";

const client = new WhitewaterClient({
  endpoints: ["http://localhost:7371", "http://localhost:7372", "http://localhost:7373"],
  apiKey: process.env.WHITEWATER_API_KEY ?? "whitewater-local-development-admin-key",
});

await client.wcl(`
  CREATE DOMAIN ops;
  CREATE FEED ops.audit;
  CREATE READER ops.audit.tail FROM ops.audit START AT BEGINNING;
`);

const exec = await client.commands([{ command: "show", kind: "feeds" }]);
console.log("executed", exec.results.length, "commands at revision", exec.revision);
