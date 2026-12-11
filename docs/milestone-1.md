# Milestone 1: the skeleton

The app starts, knows who you are, and has empty tables ready for the import.

## How a request flows

```
GET /me with a username and password
  -> SecurityConfig     is this URL allowed for this kind of user?
  -> LoginUserService   loads the user from app_user
  -> Spring Security    compares the password with the stored hash
  -> MeController       gets a LoginUser, which carries the employer ID
```

## Read the files in this order

1. `compose.yaml`: what runs in Docker
2. `V1__login.sql`, then `V2__payroll_import.sql`: the tables and their rules
3. `LoginUser.java`: why the employer ID lives in the login
4. `SecurityConfig.java`: who can call what
5. `SecurityRulesTest.java`, then `DatabaseTest.java`: proof that the rules hold
6. `PayrollFileGenerator.java`: how the test files are made

## Your turn

**Write it (step 2 of our loop).** Real files often list the same employee twice. Add a fifth kind of
bad row to `PayrollFileGenerator` that repeats the previous row's `employee_ref`. Write the test first.
Hint: `GOOD_ROW` can't spot this, because each row looks fine on its own.

**Break it (step 5).** Guess the result before you run each one:
1. Remove the `unique (...)` line from V2, and the comma at the end of the column above it. Run
   `DatabaseTest`. Which tests fail?
2. Remove the `dispatcherTypeMatchers` line, start the app and open `/imports` as `acme`. Which status
   do you get, and why?
3. After running the app once, edit a comment in V1 and start it again. What does Flyway say?

Undo each change afterwards, and the app will start again.

## Interview questions

**How do you stop one customer from seeing another's data?**
The customer ID comes from the login, never from the request, and every query filters by it.

**Why put rules in the database when Java already checks them?**
Two requests can both pass a Java check at the same moment and then both insert. A unique constraint
can't be beaten that way, and it also covers bugs and manual changes.

**Why test with real PostgreSQL instead of H2?**
H2 handles constraints and `ON CONFLICT` differently, so a test could pass there and fail in production.

**What does Flyway do?**
It runs numbered SQL files once each, in order, so every environment ends up with the same tables.

**Why bcrypt and not SHA-256 for passwords?**
SHA-256 is fast, which helps someone guessing passwords from a stolen database. Bcrypt is slow on
purpose and gives each password its own salt, so equal passwords have different hashes.
