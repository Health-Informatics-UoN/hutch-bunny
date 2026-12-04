import json
from collections.abc import Iterator
from unittest.mock import Mock, patch
from datetime import date, datetime
import pytest 
from sqlalchemy import select, cast, delete, func, text, Integer
from sqlalchemy.engine import Connection

from hutch_bunny.core.rquest_models.rule import Rule
from hutch_bunny.core.rquest_models.group import Group
from hutch_bunny.core.db.entities import Cohort, CohortDefinition, Person 
from hutch_bunny.core.rquest_models.availability import AvailabilityQuery
from hutch_bunny.core.db.sync import SyncDBClient
from hutch_bunny.core.solvers.availability_solver import (
    COHORT_DEFINITION_DESCRIPTION,
    AvailabilitySolver,
)
from hutch_bunny.core.results_modifiers import results_modifiers


@pytest.mark.integration
class TestBuildRuleQuery: 
    def test_condition_concept_query(self, db_client: SyncDBClient) -> None:
        """Test query generation for a condition concept."""
        rule = Rule(
            varname="OMOP",
            varcat="Condition", 
            type_="TEXT",
            operator="=",
            value="260139" 
        )

        mock_query = Mock(spec=AvailabilityQuery)
        availability_solver = AvailabilitySolver(db_client, mock_query)
        
        query = availability_solver._build_rule_query(rule)
        
        # Execute and verify structure
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            rows = result.fetchall()
            
            # Verify it returns person_ids
            assert all(isinstance(row[0], int) for row in rows)
            
            # Verify the SQL contains expected tables
            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
            assert "condition_occurrence" in sql_str
            assert "measurement" in sql_str
            assert "observation" in sql_str
            assert "drug_exposure" in sql_str
            assert "UNION" in sql_str
    
    def test_measurement_with_range(self, db_client: SyncDBClient) -> None:
        """Test measurement query with numeric range."""
        rule = Rule(
            varname="OMOP=46236952",  # Glomerular filtration
            varcat="Measurement",
            type_="NUM",
            operator="=",
            value="1.0|3.0"  
        )

        mock_query = Mock(spec=AvailabilityQuery)
        availability_solver = AvailabilitySolver(db_client, mock_query)
        
        query = availability_solver._build_rule_query(rule)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            rows = result.fetchall()
            
            # Verify the query filters by value_as_number
            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
            assert "value_as_number BETWEEN" in sql_str
            assert "46236952" in sql_str
            
            # Check actual results
            assert len(rows) > 0
    
    def test_age_at_diagnosis_greater_than(self, db_client: SyncDBClient) -> None:
        """Test age constraint for diagnosis after certain age."""
        rule = Rule(
            varname="OMOP",
            varcat="Condition",
            type_="TEXT",
            operator="=",
            value="432867",  # Hyperlipidemia
            time="50|:AGE:Y"  # After age 50
        )
        
        mock_query = Mock(spec=AvailabilityQuery)
        availability_solver = AvailabilitySolver(db_client, mock_query)

        query = availability_solver._build_rule_query(rule)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            # Verify age calculation in SQL
            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
            if db_client.engine.dialect.name == "postgresql":
                assert "date_part" in sql_str
            elif db_client.engine.dialect.name == "mssql":
                assert "DATEPART" in sql_str
            
            # Should have fewer results than without age constraint
            rule_no_age = Rule(
                varname="OMOP",
                varcat="Condition", 
                type_="TEXT",
                operator="=",
                value="432867"
            )
            query_no_age = availability_solver._build_rule_query(rule_no_age)
            result_no_age = conn.execute(query_no_age)
            person_ids_no_age = {row[0] for row in result_no_age}
            
            assert len(person_ids) < len(person_ids_no_age)
    
    def test_time_relative_constraint(self, db_client: SyncDBClient) -> None:
        """Test time-relative constraints (within last X months)."""
        rule = Rule(
            varname="OMOP",
            varcat="Condition",
            type_="TEXT",
            operator="=",
            value="260139",
            time="1|:TIME:M"  # Within last month
        )

        mock_query = Mock(spec=AvailabilityQuery)
        availability_solver = AvailabilitySolver(db_client, mock_query)
        
        with patch("hutch_bunny.core.solvers.rule_query_builders.datetime") as mock_datetime: 
            fixed_now = datetime(2025, 8, 7, 12, 0, 0)
            mock_datetime.now.return_value = fixed_now
            query = availability_solver._build_rule_query(rule)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            assert len(person_ids) > 0
            
            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))

            assert "condition_start_date" in sql_str
            assert "2025-07" in sql_str  # One month back from frozen time
        
    def test_secondary_modifier_single(self, db_client: SyncDBClient) -> None:
        """Test secondary modifier for condition provenance."""
        rule = Rule(
            varname="OMOP",
            varcat="Condition",
            type_="TEXT",
            operator="=",
            value="260139",
            secondary_modifier=[32020]  # EHR encounter diagnosis
        )

        mock_query = Mock(spec=AvailabilityQuery)
        availability_solver = AvailabilitySolver(db_client, mock_query)
        query = availability_solver._build_rule_query(rule)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            assert len(person_ids) > 1 

            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
            assert "condition_type_concept_id" in sql_str
            assert "32020" in sql_str
    
    def test_secondary_modifier_multiple(self, db_client: SyncDBClient) -> None:
        """Test multiple secondary modifiers with OR logic."""
        rule = Rule(
            varname="OMOP",
            varcat="Condition",
            type_="TEXT",
            operator="=",
            value="260139",
            secondary_modifier=[32020, 32021, 32022]
        )
        
        mock_query = Mock(spec=AvailabilityQuery)
        availability_solver = AvailabilitySolver(db_client, mock_query)
        query = availability_solver._build_rule_query(rule)
        
        sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
        assert sql_str.count("condition_type_concept_id") >= 3
        assert "OR" in sql_str

        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            assert len(person_ids) > 1 
    
    def test_measurement_with_range_and_time(self, db_client: SyncDBClient) -> None:
        """Test measurement with both numeric range and temporal constraint."""
        rule = Rule(
            varname="OMOP=4078285",
            varcat="Measurement",
            type_="NUM",
            operator="=",
            value="1.0|6.0",
            time="|6:TIME:M"  # Less than 6 months ago
        )
        
        mock_query = Mock(spec=AvailabilityQuery)
        availability_solver = AvailabilitySolver(db_client, mock_query)
        
        with patch("hutch_bunny.core.solvers.rule_query_builders.datetime") as mock_datetime: 
            fixed_now = datetime(2015, 10, 2, 12, 0, 0)
            mock_datetime.now.return_value = fixed_now
            query = availability_solver._build_rule_query(rule)
            with db_client.engine.connect() as conn:
                result = conn.execute(query)
                person_ids = {row[0] for row in result}

                assert len(person_ids) > 1 

                sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
                assert "value_as_number BETWEEN" in sql_str
                assert "measurement_date" in sql_str

    def test_condition_with_age_and_modifiers(self, db_client: SyncDBClient) -> None:
        """Test condition with age constraint and secondary modifiers."""
        rule = Rule(
            varname="OMOP",
            varcat="Condition",
            type_="TEXT",
            operator="=",
            value="432867",
            time="|50:AGE:Y",  # Before age 50
            secondary_modifier=[32020]
        )
        
        mock_query = Mock(spec=AvailabilityQuery)
        availability_solver = AvailabilitySolver(db_client, mock_query)

        query = availability_solver._build_rule_query(rule)
        
        sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
        assert "condition_type_concept_id" in sql_str
        assert "year_of_birth" in sql_str

    def test_age_rule_on_person_table(self, db_client: SyncDBClient) -> None: 
        """Test an AGE rule that filters the Person table by current age."""
        rule = Rule(
            varname="AGE", 
            varcat="Person", 
            type_="NUM", 
            operator="=", 
            value="20|50"
        ) 

        mock_query = Mock(spec=AvailabilityQuery)
        availability_solver = AvailabilitySolver(db_client, mock_query)
        
        group = Group(
            rules=[rule],
            rules_operator="AND"
        )
        concepts = {}
        query = availability_solver._build_group_query(group, concepts)
        sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))

        # Current age is now calculated without date function
        assert "year_of_birth" in sql_str
        assert ">= 20" in sql_str or ">=20" in sql_str
        assert "<= 50" in sql_str or "<=50" in sql_str


@pytest.mark.integration
class TestBuildGroupQuery: 
    @pytest.fixture
    def availability_solver(self, db_client: SyncDBClient) -> AvailabilitySolver:
        """Create an AvailabilitySolver with a real database connection."""
        mock_query = Mock(spec=AvailabilityQuery)
        return AvailabilitySolver(db_client, mock_query)

    @pytest.fixture
    def concepts_dict(self) -> dict[str, str]:
        """Common concepts mapping for tests."""
        return {
            "8507": "Gender",      # Male
            "8532": "Gender",      # Female
            "260139": "Condition", # Acute Bronchitis
            "432867": "Condition", # Hyperlipidemia
            "19115351": "Drug",    # Diazepam
            "8516": "Race",        # Black or African American
            "38003563": "Ethnicity" # Hispanic or Latino
        }

    def test_single_inclusion_person_rule(
        self, 
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group with single Person inclusion rule."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="=",
                    value="8507"  # Male
                )
            ],
            rules_operator="AND"
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            assert len(person_ids) > 0
            
            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
            assert "person.gender_concept_id = 8507" in sql_str
    
    def test_single_exclusion_person_rule(
        self, 
        db_client: SyncDBClient,
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group with single Person exclusion rule."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="!=",  # Exclusion
                    value="8507"  # Not Male
                )
            ],
            rules_operator="AND"
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            assert len(person_ids) > 0
            
            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
            assert "person.gender_concept_id != 8507" in sql_str
    
    def test_multiple_exclusions_person_rule_with_and(
        self,
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver,
        concepts_dict: dict[str, str]
    ) -> None:
        """Test multiple Person exclusions with AND logic."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="!=",  # Not male
                    value="8507"
                ),
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="!=",  # Not Black race
                    value="8516"
                )
            ],
            rules_operator="AND"
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            # Should get females who are not Black
            # This is the intersection of "not male" AND "not Black"
            
            # Get females
            female_query = select(Person.person_id).where(
                Person.gender_concept_id == 8532
            )
            female_result = conn.execute(female_query)
            female_ids = {row[0] for row in female_result}
            
            # Get Black individuals
            black_query = select(Person.person_id).where(
                Person.race_concept_id == 8516
            )
            black_result = conn.execute(black_query)
            black_ids = {row[0] for row in black_result}
            
            assert len(black_ids) > 0 
            assert len(person_ids) < len(female_ids)  # Less than all females
            assert len(person_ids) > 400  # But still substantial
            
            # No males in result
            male_query = select(Person.person_id).where(
                Person.gender_concept_id == 8507
            )
            male_result = conn.execute(male_query)
            male_ids = {row[0] for row in male_result}
            assert len(person_ids.intersection(male_ids)) == 0
    
    def test_single_inclusion_omop_rule(
        self, 
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group with single OMOP inclusion rule."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Condition",
                    type_="TEXT",
                    operator="=",
                    value="260139"  # Acute Bronchitis
                )
            ],
            rules_operator="AND"
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            assert len(person_ids) > 400  # ~442 expected
            assert len(person_ids) < 500
            
            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
            assert "UNION" in sql_str  # OMOP rules create UNIONs

    def test_single_exclusion_omop_rule(
        self, 
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group with single OMOP exclusion rule."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Condition",
                    type_="TEXT",
                    operator="!=",  
                    value="35626061"  # Some rare condition
                )
            ],
            rules_operator="AND"
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            # Should exclude people with this condition
            # Most people won't have it, so should be close to total
            assert len(person_ids) > 1000

    def test_two_person_rules_and(
        self, 
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group with two Person rules combined with AND."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="=",
                    value="8532"  # Female
                ),
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="=",
                    value="8516"  # Black or African American
                )
            ],
            rules_operator="AND"
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            # Should get only Black females - a subset
            assert len(person_ids) < 100  # Small intersection
            
            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
            assert "gender_concept_id = 8532" in sql_str
            assert "race_concept_id = 8516" in sql_str

    def test_multiple_omop_rules_and(
        self, 
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group with multiple OMOP rules combined with AND."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Condition",
                    type_="TEXT",
                    operator="=",
                    value="260139"  # Acute Bronchitis
                ),
                Rule(
                    varname="OMOP",
                    varcat="Condition",
                    type_="TEXT",
                    operator="=",
                    value="432867"  # Hyperlipidemia
                )
            ],
            rules_operator="AND"
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            # People with both conditions - should be small
            assert len(person_ids) > 0 
            assert len(person_ids) < 100
            
            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
            assert "INTERSECT" in sql_str

    def test_two_person_rules_or(
        self, 
        db_client: SyncDBClient,
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group with two Person rules combined with OR."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="=",
                    value="8507"  # Male
                ),
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="=",
                    value="8532"  # Female
                )
            ],
            rules_operator="OR"
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)

        sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
        assert "gender_concept_id = 8507 OR" in sql_str or "(person.gender_concept_id = 8507) OR (person.gender_concept_id = 8532)" in sql_str
        assert "gender_concept_id = 8507 AND person.gender_concept_id = 8532" not in sql_str
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            # Should get all people (male OR female)
            assert len(person_ids) > 1100  # ~1130 total

            # Compare with individual queries
            male_query = select(cast(Person.person_id, Integer)).where(Person.gender_concept_id == 8507)
            female_query = select(cast(Person.person_id, Integer)).where(Person.gender_concept_id == 8532)
            
            male_result = conn.execute(male_query).fetchall()
            male_ids = {row[0] for row in male_result}

            female_result = conn.execute(female_query).fetchall()
            female_ids = {row[0] for row in female_result}

            print(f"Male: {male_ids}")
            print(f"Female: {female_ids}")

            # OR should give us the union of both sets
            expected = male_ids.union(female_ids)
            assert person_ids == expected

    def test_inclusion_and_exclusion_and_logic(
        self, 
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group with inclusion and exclusion rules with AND."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="=",  # Inclusion
                    value="8532"  # Female
                ),
                Rule(
                    varname="OMOP",
                    varcat="Condition",
                    type_="TEXT",
                    operator="!=",  # Exclusion
                    value="432867"  # NOT Hyperlipidemia
                )
            ],
            rules_operator="AND"
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            # Females without hyperlipidemia
            # Should be less than total females
            result_all_females = conn.execute(
                availability_solver._build_group_query(
                    Group(
                        rules=[Rule(varname="OMOP", varcat="Person", 
                                  type_="TEXT", operator="=", value="8532")],
                        rules_operator="AND"
                    ),
                    concepts_dict
                )
            )
            all_females = {row[0] for row in result_all_females}
            
            assert len(person_ids) < len(all_females)
            assert len(person_ids) > 400  # Most females won't have hyperlipidemia
    
    def test_complex_mixed_rules(
        self, 
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test complex group with multiple inclusion and exclusion rules."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="=",
                    value="8532"  # Female
                ),
                Rule(
                    varname="OMOP",
                    varcat="Condition",
                    type_="TEXT",
                    operator="=",
                    value="260139"  # Acute Bronchitis
                ),
                Rule(
                    varname="OMOP",
                    varcat="Drug",
                    type_="TEXT",
                    operator="!=",
                    value="19115351"  # NOT Diazepam
                )
            ],
            rules_operator="AND"
        )

        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            # Females with bronchitis but not on Diazepam
            assert len(person_ids) > 150
            assert len(person_ids) < 250
    
    def test_group_with_age_constraints(
        self, 
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group with age-constrained rules."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="=",
                    value="8532"  # Female
                ),
                Rule(
                    varname="OMOP",
                    varcat="Condition",
                    type_="TEXT",
                    operator="=",
                    value="432867",  # Hyperlipidemia
                    time="50|:AGE:Y"  # After age 50
                )
            ],
            rules_operator="AND"
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            # Females with late-onset hyperlipidemia
            assert len(person_ids) < 50  # Should be relatively rare
            
            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
            assert "year_of_birth" in sql_str or "date_part" in sql_str.lower()

    def test_group_with_time_constraints(
        self, 
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group with time-relative constraints."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Condition",
                    type_="TEXT",
                    operator="=",
                    value="260139",  # Acute Bronchitis
                    time="1|:TIME:M"  # Greater than a month (ago)
                ),
                Rule(
                    varname="OMOP",
                    varcat="Condition",
                    type_="TEXT",
                    operator="=",
                    value="260139",  # Same condition
                    time="|1:TIME:M"  # Less than a month ago 
                )
            ],
            rules_operator="OR"  # Either recent or old
        )
        
        with patch("hutch_bunny.core.solvers.rule_query_builders.datetime") as mock_datetime: 
            fixed_now = datetime(2015, 10, 2, 12, 0, 0)
            mock_datetime.now.return_value = fixed_now
            query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            # Should get people with bronchitis at any time
            assert len(person_ids) > 400
    
    def test_group_with_measurement_ranges(
        self, 
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group with measurement value ranges."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP=46236952",  # Glomerular filtration
                    varcat="Measurement",
                    type_="NUM",
                    operator="=",
                    value="1.0|3.0"  # Range
                ),
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="=",
                    value="8507"  # Male
                )
            ],
            rules_operator="AND"
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            # Males with specific GFR range
            assert len(person_ids) > 0
            
            sql_str = str(query.compile(compile_kwargs={"literal_binds": True}))
            assert "value_as_number BETWEEN" in sql_str
    
    def test_empty_group_results(
        self, 
        db_client: SyncDBClient, 
        availability_solver: AvailabilitySolver, 
        concepts_dict: dict[str, str]
    ) -> None:
        """Test group that produces no results."""
        group = Group(
            rules=[
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="=",
                    value="8507"  # Male
                ),
                Rule(
                    varname="OMOP",
                    varcat="Person",
                    type_="TEXT",
                    operator="=",
                    value="8532"  # Female
                )
            ],
            rules_operator="AND"  # Impossible: Male AND Female
        )
        
        query = availability_solver._build_group_query(group, concepts_dict)
        
        with db_client.engine.connect() as conn:
            result = conn.execute(query)
            person_ids = {row[0] for row in result}
            
            assert len(person_ids) == 0
    


AVAILABILITY_QUERY_PATH = "tests/queries/availability/availability.json"  # gender 8507
AGE_QUERY_PATH = "tests/queries/availability/age.json"  # AGE rule: aged 20-30


@pytest.mark.integration
class TestAgeQuery:
    """Run the person AGE query through the solver with a fixed current date (#223)."""

    @pytest.fixture
    def age_query(self) -> AvailabilityQuery:
        with open(AGE_QUERY_PATH) as f:
            return AvailabilityQuery.model_validate(json.load(f))

    def test_age_query_counts_people_in_age_range(
        self, db_client: SyncDBClient, age_query: AvailabilityQuery
    ) -> None:
        """Test the solver count matches a direct count of people aged 20-30 at the fixed date."""
        availability_solver = AvailabilitySolver(db_client, age_query)
        modifiers = results_modifiers(low_number_suppression_threshold=0, rounding_target=0)

        with patch("hutch_bunny.core.solvers.rule_query_builders.datetime") as mock_datetime:
            fixed_now = datetime(2025, 8, 7, 12, 0, 0)
            mock_datetime.now.return_value = fixed_now
            count = availability_solver.solve_query(modifiers)

        age = fixed_now.year - Person.year_of_birth
        expected_query = select(func.count()).select_from(Person).where(age >= 20, age <= 30)
        with db_client.engine.connect() as conn:
            expected = conn.execute(expected_query).scalar_one()

        assert count == expected

    def test_age_query_counts(
        self, db_client: SyncDBClient, age_query: AvailabilityQuery
    ) -> None:
        """Test the age query returns fixed counts with and without modifiers."""
        test_cases = [
            # (low number suppression, rounding, expected count)
            (10, 10, 150),
            (0, 0, 147),
        ]

        availability_solver = AvailabilitySolver(db_client, age_query)

        with patch("hutch_bunny.core.solvers.rule_query_builders.datetime") as mock_datetime:
            fixed_now = datetime(2025, 8, 7, 12, 0, 0)
            mock_datetime.now.return_value = fixed_now

            for low_number, rounding, expected_count in test_cases:
                modifiers = results_modifiers(
                    low_number_suppression_threshold=low_number, rounding_target=rounding
                )
                count = availability_solver.solve_query(modifiers)
                assert count == expected_count


@pytest.mark.integration
class TestDateRanges:
    """Run date based ranges (age at event and relative time) through the rule query builder."""

    def test_age_at_event_range(self, db_client: SyncDBClient) -> None:
        """Test an age at event range applies both bounds to the same event."""
        test_cases = [
            # (time, expected people with Hyperlipidemia)
            ("50|:AGE:Y", 64),  # aged 50 or over at diagnosis
            ("|60:AGE:Y", 84),  # aged 60 or under at diagnosis
            ("50|60:AGE:Y", 38),  # aged 50 to 60 at diagnosis
        ]

        availability_solver = AvailabilitySolver(db_client, Mock(spec=AvailabilityQuery))

        for time, expected_count in test_cases:
            rule = Rule(
                varname="OMOP",
                varcat="Condition",
                type_="TEXT",
                operator="=",
                value="432867",  # Hyperlipidemia
                time=time,
            )
            query = availability_solver._build_rule_query(rule)

            with db_client.engine.connect() as conn:
                person_ids = {row[0] for row in conn.execute(query)}

            assert len(person_ids) == expected_count, time

    def test_relative_time_range(self, db_client: SyncDBClient) -> None:
        """Test a relative time range applies both bounds, with a fixed current date."""
        test_cases = [
            # (time, expected people with Hyperlipidemia)
            ("120|:TIME:M", 99),  # more than 10 years ago
            ("|360:TIME:M", 78),  # within the last 30 years
            ("120|360:TIME:M", 67),  # between 10 and 30 years ago
        ]

        availability_solver = AvailabilitySolver(db_client, Mock(spec=AvailabilityQuery))

        with patch("hutch_bunny.core.solvers.rule_query_builders.datetime") as mock_datetime:
            fixed_now = datetime(2025, 8, 7, 12, 0, 0)
            mock_datetime.now.return_value = fixed_now

            for time, expected_count in test_cases:
                rule = Rule(
                    varname="OMOP",
                    varcat="Condition",
                    type_="TEXT",
                    operator="=",
                    value="432867",  # Hyperlipidemia
                    time=time,
                )
                query = availability_solver._build_rule_query(rule)

                with db_client.engine.connect() as conn:
                    person_ids = {row[0] for row in conn.execute(query)}

                assert len(person_ids) == expected_count, time


@pytest.mark.integration
class TestPersistResults:
    """Writing the counted person IDs to the OMOP cohort tables when PERSIST_RESULTS_ENABLED is set."""

    @pytest.fixture
    def availability_query(self) -> AvailabilityQuery:
        with open(AVAILABILITY_QUERY_PATH) as f:
            return AvailabilityQuery.model_validate(json.load(f))

    @pytest.fixture
    def cleanup_cohort(self, db_client: SyncDBClient, availability_query: AvailabilityQuery) -> Iterator[None]:
        yield
        # Nothing can have been written, and a read-only DuckDB file rejects the delete
        if not db_client.supports_persist_results:
            return
        definition_ids = select(CohortDefinition.cohort_definition_id).where(
            CohortDefinition.cohort_definition_name == availability_query.uuid
        )
        with db_client.engine.begin() as conn:
            conn.execute(delete(Cohort).where(Cohort.cohort_definition_id.in_(definition_ids)))
            conn.execute(
                delete(CohortDefinition).where(
                    CohortDefinition.cohort_definition_name == availability_query.uuid
                )
            )

    @pytest.mark.usefixtures("cleanup_cohort")
    def test_persist_results_writes_cohort(
        self, db_client: SyncDBClient, availability_query: AvailabilityQuery
    ) -> None:
        """Test the counted person IDs are written to cohort, linked to a new cohort_definition."""
        if not db_client.supports_persist_results:
            pytest.skip("Persisting results is not supported by this DB client (e.g. Snowflake, DuckDB)")

        availability_solver = AvailabilitySolver(db_client, availability_query)
        modifiers = results_modifiers(low_number_suppression_threshold=0, rounding_target=0)

        with patch("hutch_bunny.core.solvers.availability_solver.settings.PERSIST_RESULTS_ENABLED", True):
            count = availability_solver.solve_query(modifiers)

        with db_client.engine.connect() as conn:
            definition = conn.execute(
                select(CohortDefinition).where(
                    CohortDefinition.cohort_definition_name == availability_query.uuid
                )
            ).one()
            cohort_rows = conn.execute(
                select(Cohort).where(Cohort.cohort_definition_id == definition.cohort_definition_id)
            ).all()
            expected_person_ids = set(
                conn.execute(select(Person.person_id).where(Person.gender_concept_id == 8507)).scalars()
            )

        assert count == len(expected_person_ids)
        assert {row.subject_id for row in cohort_rows} == expected_person_ids
        assert all(
            row.cohort_start_date == row.cohort_end_date == date.today() for row in cohort_rows
        )
        assert definition.cohort_definition_description.startswith(COHORT_DEFINITION_DESCRIPTION)
        assert definition.definition_type_concept_id == 0
        assert definition.cohort_definition_syntax is None
        assert definition.subject_concept_id == 1147314
        assert definition.cohort_initiation_date == date.today()

    @pytest.mark.usefixtures("cleanup_cohort")
    def test_persist_results_disabled_writes_nothing(
        self, db_client: SyncDBClient, availability_query: AvailabilityQuery
    ) -> None:
        """Test nothing is written to the cohort tables when PERSIST_RESULTS_ENABLED is off."""
        availability_solver = AvailabilitySolver(db_client, availability_query)
        modifiers = results_modifiers(low_number_suppression_threshold=0, rounding_target=0)

        with patch("hutch_bunny.core.solvers.availability_solver.settings.PERSIST_RESULTS_ENABLED", False):
            availability_solver.solve_query(modifiers)

        with db_client.engine.connect() as conn:
            written = conn.execute(
                select(func.count()).select_from(CohortDefinition).where(
                    CohortDefinition.cohort_definition_name == availability_query.uuid
                )
            ).scalar_one()

        assert written == 0

    @pytest.mark.usefixtures("cleanup_cohort")
    def test_persist_results_skipped_when_db_client_unsupported(
        self, db_client: SyncDBClient, availability_query: AvailabilityQuery
    ) -> None:
        """Test nothing is written when the DB client does not support persisting results (e.g. Snowflake)."""
        availability_solver = AvailabilitySolver(db_client, availability_query)
        modifiers = results_modifiers(low_number_suppression_threshold=0, rounding_target=0)

        with (
            patch("hutch_bunny.core.solvers.availability_solver.settings.PERSIST_RESULTS_ENABLED", True),
            patch.object(db_client, "supports_persist_results", False),
        ):
            count = availability_solver.solve_query(modifiers)

        with db_client.engine.connect() as conn:
            written = conn.execute(
                select(func.count()).select_from(CohortDefinition).where(
                    CohortDefinition.cohort_definition_name == availability_query.uuid
                )
            ).scalar_one()
            expected = conn.execute(
                select(func.count()).select_from(Person).where(Person.gender_concept_id == 8507)
            ).scalar_one()

        assert written == 0
        assert count == expected

    @pytest.mark.usefixtures("cleanup_cohort")
    def test_persist_results_write_failure_still_returns_count(
        self, db_client: SyncDBClient, availability_query: AvailabilityQuery
    ) -> None:
        """Test a failed write is rolled back and the count is still returned, without persisting."""
        if not db_client.supports_persist_results:
            pytest.skip("Persisting results is not supported by this DB client (e.g. Snowflake, DuckDB)")

        availability_solver = AvailabilitySolver(db_client, availability_query)
        modifiers = results_modifiers(low_number_suppression_threshold=0, rounding_target=0)
        write_cohort = availability_solver._write_cohort

        def write_cohort_then_fail(con: Connection, person_ids_query: object) -> int:
            # Write the cohort, then hit a real database error, which leaves the
            # transaction aborted on Postgres, so the count only works after a rollback
            write_cohort(con, person_ids_query)  # type: ignore[arg-type]
            con.execute(text("SELECT * FROM table_that_does_not_exist"))
            return 0

        with (
            patch("hutch_bunny.core.solvers.availability_solver.settings.PERSIST_RESULTS_ENABLED", True),
            patch.object(availability_solver, "_write_cohort", side_effect=write_cohort_then_fail),
            patch("hutch_bunny.core.solvers.availability_solver.logger") as mock_logger,
        ):
            count = availability_solver.solve_query(modifiers)

        with db_client.engine.connect() as conn:
            written = conn.execute(
                select(func.count()).select_from(CohortDefinition).where(
                    CohortDefinition.cohort_definition_name == availability_query.uuid
                )
            ).scalar_one()
            expected = conn.execute(
                select(func.count()).select_from(Person).where(Person.gender_concept_id == 8507)
            ).scalar_one()

        assert written == 0
        assert count == expected
        mock_logger.warning.assert_called_once()
        assert "Unable to persist results" in mock_logger.warning.call_args[0][0]

    @pytest.mark.usefixtures("cleanup_cohort")
    def test_persist_results_commit_failure_still_returns_count(
        self, db_client: SyncDBClient, availability_query: AvailabilityQuery
    ) -> None:
        """Test a failed commit is rolled back and the count is still returned, without persisting."""
        if not db_client.supports_persist_results:
            pytest.skip("Persisting results is not supported by this DB client (e.g. Snowflake, DuckDB)")

        availability_solver = AvailabilitySolver(db_client, availability_query)
        modifiers = results_modifiers(low_number_suppression_threshold=0, rounding_target=0)

        with (
            patch("hutch_bunny.core.solvers.availability_solver.settings.PERSIST_RESULTS_ENABLED", True),
            patch.object(Connection, "commit", side_effect=RuntimeError("commit failed")),
            patch("hutch_bunny.core.solvers.availability_solver.logger") as mock_logger,
        ):
            count = availability_solver.solve_query(modifiers)

        with db_client.engine.connect() as conn:
            written = conn.execute(
                select(func.count()).select_from(CohortDefinition).where(
                    CohortDefinition.cohort_definition_name == availability_query.uuid
                )
            ).scalar_one()
            expected = conn.execute(
                select(func.count()).select_from(Person).where(Person.gender_concept_id == 8507)
            ).scalar_one()

        assert written == 0
        assert count == expected
        mock_logger.warning.assert_called_once()
        assert "commit failed" in mock_logger.warning.call_args[0][0]
