const { z } = require('zod');

const createJobSchema = z.object({
  type: z.string().min(1, 'Job type is required').max(100),
  payload: z.record(z.any()).optional().default({}),
  priority: z.union([
    z.enum(['HIGH', 'NORMAL', 'LOW']),
    z.number().int().min(1).max(3)
  ]).optional().default('NORMAL'),
  maxRetries: z.number().int().min(0).max(10).optional().default(3),
  idempotencyKey: z.string().min(1).max(255).optional().nullable()
});

function validateBody(schema) {
  return (req, res, next) => {
    const result = schema.safeParse(req.body);
    if (!result.success) {
      const issues = result.error.issues.map(i => ({
        field: i.path.join('.'),
        message: i.message
      }));
      return res.status(400).json({
        error: 'Validation Error',
        details: issues
      });
    }
    req.body = result.data;
    next();
  };
}

module.exports = {
  createJobSchema,
  validateBody
};