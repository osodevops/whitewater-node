import { ReaderStart, WhitewaterClient } from "../dist/index.js";

const client = new WhitewaterClient({
  endpoints: ["http://localhost:7371", "http://localhost:7372", "http://localhost:7373"],
  apiKey: process.env.WHITEWATER_API_KEY ?? "whitewater-local-development-admin-key",
});

const demo = await client.createDomain("demo");
await demo.createFeed("work");
await demo.createSubscription("audit", "work", ReaderStart.beginning());

const member = demo.memberClient("audit");
const joined = await member.join();
console.log("joined epoch", joined.ownershipEpoch);
