const { emailHandler } = require('./emailHandler');
const { reportHandler } = require('./reportHandler');
const { webhookHandler } = require('./webhookHandler');

const handlerRegistry = {
  send_email: emailHandler,
  generate_report: reportHandler,
  webhook_call: webhookHandler
};

function getHandler(type) {
  return handlerRegistry[type] || null;
}

function registerHandler(type, handlerFn) {
  handlerRegistry[type] = handlerFn;
}

module.exports = {
  handlerRegistry,
  getHandler,
  registerHandler
};