# Test-driven changes

An independent tester fixes the acceptance revision and demonstrates a
reproducible failure. Record the input, environment, expected observation,
and actual result. In the isolated attempt, add the smallest unit case and
change that resolves the failure. Rerun the case, adjacent regressions, and
all mandatory suites before review. Keep protected tests independent.

Before admitting an implementation attempt, independently map requirements
and risks to acceptance, denial and failure cases. Include affected security
and nonfunctional conditions. Review the oracle using positive and negative
examples; test mutation sensitivity where applicable. Keep hidden evaluation
data and acceptance changes outside the candidate writer's authority. Run
the applicable existing regression and security suite before promotion, even
when a quick local affected-test run passes.
