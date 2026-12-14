import math
import unittest
from causal_graph_agent.scm import FiniteSCM, Mechanism, World
from causal_graph_agent.research import confounded_model, calibration, wilson, benchmark


def ambiguous():
    return FiniteSCM([World({'u':0},.25),World({'u':1},.75)],{
        'a':Mechanism((),lambda s:0),
        'y':Mechanism(('a','u'),lambda s:s['a']*s['u'])},
        assumptions=('Known joint distribution and invariant mechanisms.',))


class SCMTests(unittest.TestCase):
    def test_ambiguous_abduction_retains_weights(self):
        model=ambiguous()
        posterior,likelihood=model.abduct({'y':0})
        self.assertEqual(likelihood,1)
        self.assertEqual([w.probability for w in posterior],[.25,.75])
        result=model.counterfactual({'y':0},{'a':1},'y')
        self.assertEqual(result.posterior_worlds,2)
        self.assertEqual(result.probability(1),.75)
        self.assertAlmostEqual(result.mean,.75)
        self.assertAlmostEqual(result.variance,.1875)
        self.assertGreater(result.entropy_bits,0)
        self.assertEqual(result.quantile(.1),0)
        self.assertEqual(result.quantile(.9),1)
        self.assertEqual(result.kind,'scm_counterfactual_estimate')

    def test_abduction_action_prediction_same_world(self):
        model=ambiguous()
        result=model.counterfactual({'u':1},{'a':1},'y')
        self.assertEqual(result.probability(1),1)
        self.assertEqual(result.evidence_probability,.75)
        self.assertEqual(result.posterior_worlds,1)
        effect=model.estimate_effect({'a':1},'y')
        self.assertAlmostEqual(effect['effect'],.75)
        self.assertAlmostEqual(effect['individual_effects'].variance,.1875)

    def test_zero_evidence_unknown_variables_and_illegal_do(self):
        model=ambiguous()
        with self.assertRaises(ValueError): model.counterfactual({'y':1},{'a':1},'y')
        with self.assertRaises(ValueError): model.observe({'unknown':1},'y')
        with self.assertRaises(ValueError): model.intervene('u',1,'y')
        with self.assertRaises(ValueError): model.observe({},'unknown')

    def test_confounding_reverses_association(self):
        model=confounded_model()
        association=model.observe({'treatment':1},'recovered').mean-model.observe({'treatment':0},'recovered').mean
        effect=model.estimate_effect({'treatment':1},'recovered',{'treatment':0})['effect']
        self.assertAlmostEqual(association,-.3)
        self.assertAlmostEqual(effect,.1)
        self.assertEqual(model.edge_status[('U','treatment')],'ASSUMED')
        model.update_hypothesis(('U','treatment'),experimental_support=False,provenance='negative-controlled-test')
        self.assertEqual(model.edge_status[('U','treatment')],'REJECTED')
        # Recording external evidence does not silently change structural equations.
        self.assertAlmostEqual(model.estimate_effect({'treatment':1},'recovered',{'treatment':0})['effect'],.1)

    def test_invalid_probability_and_graph(self):
        m={'y':Mechanism(('u',),lambda s:s['u'])}
        for weights in ([.1,.1],[-.1,1.1],[math.nan,1]):
            with self.assertRaises(ValueError): FiniteSCM([World({'u':0},weights[0]),World({'u':1},weights[1])],m,assumptions=('known',))
        with self.assertRaises(ValueError): FiniteSCM([World({},1)],{'a':Mechanism(('b',),lambda s:0),'b':Mechanism(('a',),lambda s:0)},assumptions=('known',))
        with self.assertRaises(ValueError): FiniteSCM([World({},1)],{'a':Mechanism(('missing',),lambda s:0)},assumptions=('known',))
        with self.assertRaises(ValueError): FiniteSCM([World({},1)],{},assumptions=())

    def test_inputs_are_defensively_copied(self):
        worlds=[World({'u':0},.5),World({'u':1},.5)]
        model=FiniteSCM(worlds,{'y':Mechanism(('u',),lambda s:s['u'])},assumptions=('known',))
        worlds[0].values['u']=99
        posterior,_=model.abduct({})
        posterior[0].values['u']=98
        self.assertEqual(model.observe({},'y').probability(1),.5)

    def test_seeded_sampling_and_calibration(self):
        model=ambiguous()
        self.assertEqual(model.sample(20,5,{'a':1}),model.sample(20,5,{'a':1}))
        rows=model.sample(5000,7,{'a':1})
        result=calibration([.75]*len(rows),[r['y'] for r in rows])
        self.assertLess(result['expected_calibration_error'],.03)
        self.assertAlmostEqual(result['brier_score'],.1875,delta=.02)
        lo,hi=wilson(75,100)
        self.assertLess(lo,.75)
        self.assertGreater(hi,.75)
        with self.assertRaises(ValueError): calibration([float('nan')],[1])

    def test_reproducible_research_report(self):
        report=benchmark(range(3),100)
        self.assertEqual(report,benchmark(range(3),100))
        self.assertAlmostEqual(report['ground_truth_interventional_effect'],.1)
        self.assertLess(report['observational_association'],0)
        self.assertGreater(report['calibration']['n'],0)
