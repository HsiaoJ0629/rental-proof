# Rental Proof

Portfolio project: renters prove income without handing over documents. The owner knows Spring Boot
and is learning Kafka, Spring Batch and PostgreSQL.

## Commands
- All tests (needs Docker): `./mvnw test`
- Tests that don't need Docker: `./mvnw test -Dtest="SecurityRulesTest,PayrollFileGeneratorTest,PayrollLineParserTest"`
- Full check, required before every commit: `powershell -ExecutionPolicy Bypass -File scripts/prove.ps1`

## Rules
- One milestone at a time. Stop after each and wait for the owner.
- Write the test first and see it fail.
- Comments teach: explain each new Kafka, Batch, PostgreSQL or security idea where it first appears,
  and what goes wrong without it. Don't comment ordinary Spring Boot code.
- `employerId` comes from `LoginUser`, never from the request.
- Any insert that can be retried uses `ON CONFLICT DO NOTHING` backed by a unique constraint.
- Never edit a Flyway migration that has been committed. Add a new one.
- Made-up data only. Never log names or incomes.
- If a mistake repeats, prevent it with a constraint or test before adding a rule here.
