// Minimal Node-RED settings for this project (run with: npm start).
const path = require('path');
module.exports = {
  flowFile: path.join(__dirname, 'flows.json'),   // absolute path: works from any working directory
  flowFilePretty: true,
  credentialSecret: false,          // flows.json contains no credentials (local broker, Kafka and InfluxDB without auth)
  uiPort: process.env.PORT || 1880,
  logging: { console: { level: 'info', metrics: false, audit: false } },
  editorTheme: { projects: { enabled: false } }
};
