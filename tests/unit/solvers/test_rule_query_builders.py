import pytest
from datetime import datetime
from dateutil.relativedelta import relativedelta
from unittest.mock import Mock, patch
from sqlalchemy import func, text, Column, Date, Table, MetaData
from sqlalchemy.sql import CompoundSelect
from sqlalchemy.sql.elements import literal_column
from sqlalchemy.dialects import postgresql

from hutch_bunny.core.solvers.rule_query_builders import SQLDialectHandler, OMOPRuleQueryBuilder, PersonConstraintBuilder


class TestSQLDialectHandler:

    def test_get_year_difference_unsupported_dialect(self) -> None:
        """Test that an unsupported dialect raises NotImplementedError."""
        metadata = MetaData()
        test_table = Table(
            "test", metadata,
            Column("start_date", Date),
            Column("birth_date", Date),
        )

        # Mock engine with unsupported dialect name
        engine = Mock()
        engine.dialect.name = "mysql"  

        start_date = test_table.c.start_date
        birth_date = test_table.c.birth_date

        with pytest.raises(NotImplementedError, match="Unsupported database dialect"):
            SQLDialectHandler.get_year_difference(engine, start_date, birth_date)

    def test_get_year_difference_postgresql(self) -> None:
        """Test PostgreSQL dialect returns correct function."""
        engine = Mock()
        engine.dialect.name = "postgresql"

        metadata = MetaData()
        test_table = Table(
            "test", metadata,
            Column("start_date", Date),
            Column("year_of_birth", Date),
        )

        start_date = test_table.c.start_date
        year_of_birth = test_table.c.year_of_birth

        result = SQLDialectHandler.get_year_difference(engine, start_date, year_of_birth)

        assert str(result) == str(
            func.date_part("year", start_date) - year_of_birth
        )

    def test_get_year_difference_duckdb(self) -> None:
        """Test DuckDB dialect returns correct function."""
        engine = Mock()
        engine.dialect.name = "duckdb"

        metadata = MetaData()
        test_table = Table(
            "test", metadata,
            Column("start_date", Date),
            Column("year_of_birth", Date),
        )

        start_date = test_table.c.start_date
        year_of_birth = test_table.c.year_of_birth

        result = SQLDialectHandler.get_year_difference(engine, start_date, year_of_birth)

        assert str(result) == str(
            func.date_part("year", start_date) - year_of_birth
        )

    def test_get_year_difference_mssql(self) -> None:
        """Test MSSQL dialect returns correct function."""
        engine = Mock()
        engine.dialect.name = "mssql"

        metadata = MetaData()
        test_table = Table(
            "test", metadata,
            Column("start_date", Date),
            Column("year_of_birth", Date),
        )

        start_date = test_table.c.start_date
        year_of_birth = test_table.c.year_of_birth

        result = SQLDialectHandler.get_year_difference(engine, start_date, year_of_birth)

        assert str(result) == str(
            func.DATEPART(text("year"), start_date) - year_of_birth
        )

    def test_get_year_difference_snowflake(self) -> None:
        """Test Snowflake dialect returns correct function."""
        engine = Mock()
        engine.dialect.name = "snowflake"

        metadata = MetaData()
        test_table = Table(
            "test", metadata,
            Column("start_date", Date),
            Column("year_of_birth", Date),
        )

        start_date = test_table.c.start_date
        year_of_birth = test_table.c.year_of_birth

        result = SQLDialectHandler.get_year_difference(engine, start_date, year_of_birth)

        assert str(result) == str(
            func.YEAR(start_date) - year_of_birth)


    def test_get_year_difference_with_actual_column_elements(self) -> None:
        """Test with actual SQLAlchemy column elements."""
        from sqlalchemy import Column, Date, Integer, create_engine
        from sqlalchemy.orm import declarative_base

        Base = declarative_base()

        class TestTable(Base):
            __tablename__ = 'test'
            id = Column(Integer, primary_key=True)
            start_date = Column(Date)
            birth_date = Column(Date)

        # Test with PostgreSQL
        pg_engine = create_engine("postgresql+psycopg://user:pass@localhost/db")
        result = SQLDialectHandler.get_year_difference(
            pg_engine,
            TestTable.start_date,
            TestTable.birth_date
        )

        # Verify it produces valid SQL when compiled
        compiled = str(result.compile(
            dialect=postgresql.dialect(), 
            compile_kwargs={"literal_binds": True}
        ))
        assert "date_part" in compiled
        assert "year" in compiled


class TestOMOPRuleQueryBuilder():
    
    def test_add_concept_constraint(self) -> None:
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        concept_id = 111
        builder.add_concept_constraint(concept_id)

        compiled = builder.condition_query.compile(compile_kwargs={"literal_binds": True})
        sql_str = str(compiled)

        assert "WHERE condition_occurrence.condition_concept_id = 111" in sql_str

    @patch("hutch_bunny.core.solvers.rule_query_builders.SQLDialectHandler.get_year_difference")
    def test_add_age_constraint(self, mock_get_year_diff: Mock) -> None:
        mock_get_year_diff.return_value = literal_column("25")

        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        builder.add_age_constraint("20", "")  # age > 20

        compiled = builder.condition_query.compile(compile_kwargs={"literal_binds": True})
        sql_str = str(compiled)

        assert "25 >= 20" in sql_str

    @patch("hutch_bunny.core.solvers.rule_query_builders.SQLDialectHandler.get_year_difference")
    def test_add_age_constraint_bounds(self, mock_get_year_diff: Mock) -> None:
        """Test each set bound of an age at event becomes its own constraint on the same event."""
        mock_get_year_diff.return_value = literal_column("25")

        test_cases = [
            ("50", "", ["25 >= 50"]),
            ("", "60", ["25 <= 60"]),
            ("50", "60", ["25 >= 50", "25 <= 60"]),
        ]

        for greater_than_value, less_than_value, expected_sql_parts in test_cases:
            mock_db_manager = Mock()
            builder = OMOPRuleQueryBuilder(mock_db_manager)

            builder.add_age_constraint(greater_than_value, less_than_value)

            compiled = builder.condition_query.compile(compile_kwargs={"literal_binds": True})
            sql_str = str(compiled)

            # Both bounds apply through a single join to person, so they test the same event
            assert sql_str.count("JOIN person") == 1
            for expected in expected_sql_parts:
                assert expected in sql_str

    def test_add_age_constraint_no_bounds(self) -> None:
        """Test an age at event with no bounds leaves the query unchanged."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)
        condition_query = builder.condition_query

        builder.add_age_constraint("", "")

        assert builder.condition_query is condition_query

    def test_add_temporal_constraint_only_left_constraint_present(self) -> None:
        greater_than_value = "1"
        less_than_value = ""

        fixed_now = datetime(2025, 8, 7, 12, 0, 0)

        time_to_use = int(greater_than_value) * -1
        relative_date = fixed_now + relativedelta(months=time_to_use)

        expected_date_str = relative_date.strftime("%Y-%m-%d %H:%M:%S")
        expected_sql_fragment = f"condition_occurrence.condition_start_date <= '{expected_date_str}'"

        with patch("hutch_bunny.core.solvers.rule_query_builders.datetime") as mock_datetime: 
            mock_datetime.now.return_value = fixed_now

            mock_db_manager = Mock()
            builder = OMOPRuleQueryBuilder(mock_db_manager)

            builder.add_temporal_constraint(greater_than_value, less_than_value )

            compiled = builder.condition_query.compile(
                compile_kwargs={"literal_binds": True}
            )
            sql_str = str(compiled)

            assert expected_sql_fragment in sql_str
    
    def test_add_temporal_constraint_only_right_constraint_present(self) -> None: 
        greater_than_value = ""
        less_than_value = "1"

        fixed_now = datetime(2025, 8, 7, 12, 0, 0)

        time_to_use = int(less_than_value) * -1
        relative_date = fixed_now + relativedelta(months=time_to_use)

        expected_date_str = relative_date.strftime("%Y-%m-%d %H:%M:%S")
        expected_sql_fragment = f"condition_occurrence.condition_start_date >= '{expected_date_str}'"

        with patch("hutch_bunny.core.solvers.rule_query_builders.datetime") as mock_datetime: 
            mock_datetime.now.return_value = fixed_now

            mock_db_manager = Mock()
            builder = OMOPRuleQueryBuilder(mock_db_manager)

            builder.add_temporal_constraint(greater_than_value, less_than_value)

            compiled = builder.condition_query.compile(
                compile_kwargs={"literal_binds": True}
            )
            sql_str = str(compiled)

            assert expected_sql_fragment in sql_str

    def test_add_temporal_constraint_no_input(self) -> None: 
        greater_than_value = ""
        less_than_value = ""

        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        with pytest.raises(ValueError): 
            builder.add_temporal_constraint(greater_than_value, less_than_value)
    
    def test_add_temporal_constraint_both_inputs(self) -> None:
        greater_than_value = "1"
        less_than_value = "2"

        fixed_now = datetime(2025, 8, 7, 12, 0, 0)

        # Between 1 and 2 months ago: on or before now - 1 month, and on or after now - 2 months
        before_date_str = (fixed_now + relativedelta(months=-1)).strftime("%Y-%m-%d %H:%M:%S")
        after_date_str = (fixed_now + relativedelta(months=-2)).strftime("%Y-%m-%d %H:%M:%S")

        with patch("hutch_bunny.core.solvers.rule_query_builders.datetime") as mock_datetime:
            mock_datetime.now.return_value = fixed_now

            mock_db_manager = Mock()
            builder = OMOPRuleQueryBuilder(mock_db_manager)

            builder.add_temporal_constraint(greater_than_value, less_than_value)

            compiled = builder.condition_query.compile(
                compile_kwargs={"literal_binds": True}
            )
            sql_str = str(compiled)

            assert f"condition_occurrence.condition_start_date <= '{before_date_str}'" in sql_str
            assert f"condition_occurrence.condition_start_date >= '{after_date_str}'" in sql_str

    def test_add_numeric_range_with_no_input(self) -> None: 
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        builder.add_numeric_range()

        measurement_sql = str(builder.measurement_query.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True}
        ))
        observation_sql = str(builder.observation_query.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True}
        ))
        condition_sql = str(builder.condition_query.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True}
        ))
        drug_sql = str(builder.drug_query.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True}
        ))

        assert "measurement.person_id" in measurement_sql
        assert "observation.person_id" in observation_sql
        assert "condition_occurrence.person_id" in condition_sql
        assert "drug_exposure.person_id" in drug_sql

    def test_add_numeric_range_with_valid_range(self) -> None: 
        """Test adding a valid numeric range."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        builder.add_numeric_range()

        builder.add_numeric_range(10.5, 20.5)
        
        measurement_sql = str(builder.measurement_query.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True}
        ))
        observation_sql = str(builder.observation_query.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True}
        ))

        assert "value_as_number BETWEEN 10.5 AND 20.5" in measurement_sql
        assert "value_as_number BETWEEN 10.5 AND 20.5" in observation_sql

    def test_add_numeric_range_with_inverted_range(self) -> None:
        """Test correct error raised when min > max ."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        with pytest.raises(ValueError): 
            builder.add_numeric_range(20.0, 10.0)
        
    def test_add_secondary_modifiers_empty_list(self) -> None:
        """Test with empty list - no constraints should be added."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        builder.add_secondary_modifiers([])
        
        # Check all queries remain unchanged
        condition_sql = str(builder.condition_query.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True}
        ))
        measurement_sql = str(builder.measurement_query.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True}
        ))

        assert "condition_type_concept_id" not in condition_sql
        assert "condition_type_concept_id" not in measurement_sql
        assert "condition_occurrence.person_id" in condition_sql
        assert "measurement.person_id" in measurement_sql

    def test_add_secondary_modifiers_single_valid_id(self) -> None:
        """Test with single valid modifier ID."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        builder.add_secondary_modifiers([32020])
        
        condition_sql = str(builder.condition_query.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True}
        ))
        
        assert "condition_type_concept_id = 32020" in condition_sql
        assert " OR " not in condition_sql
        
        measurement_sql = str(builder.measurement_query.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True}
        ))
        assert "condition_type_concept_id" not in measurement_sql

    @pytest.mark.parametrize("invalid_input", [None, 32020, "32020", {"id": 32020}])
    def test_add_secondary_modifiers_invalid_input_type(self, invalid_input: None | int | str | dict) -> None:
        """Test with invalid input types - should raise appropriate error."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        with pytest.raises((TypeError, AttributeError)):
            builder.add_secondary_modifiers(invalid_input)

    def test_build_default_queries_no_constraints(self) -> None:
        """Test that build() returns a CompoundSelect (UNION) object."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        result = builder.build()

        query_str = str(result)

        assert isinstance(result, CompoundSelect)
        assert "measurement.person_id" in query_str
        assert "observation.person_id" in query_str
        assert "condition_occurrence.person_id" in query_str
        assert "drug_exposure.person_id" in query_str
        assert "UNION" in query_str

    def test_build_does_not_include_specimen_when_feature_disabled(self) -> None:
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        query_str = str(builder.build())

        assert "specimen.person_id" not in query_str

    def test_build_includes_specimen_when_feature_enabled(self) -> None:
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager, include_specimen=True)

        query_str = str(builder.build())

        assert "specimen.person_id" in query_str

    def test_build_does_not_include_death_when_feature_disabled(self) -> None:
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager, varcat="Death")

        query_str = str(builder.build())

        assert "death.person_id" not in query_str

    def test_build_includes_death_when_feature_enabled(self) -> None:
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(
            mock_db_manager, include_death=True, varcat="Death"
        )

        query_str = str(builder.build())

        assert "death.person_id" in query_str

    def test_death_varcat_bypasses_union_with_clinical_tables(self) -> None:
        """A Death rule should only ever query the death table, mirroring Location's bypass."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(
            mock_db_manager, include_death=True, varcat="Death"
        )

        query_str = str(builder.build())

        assert "death.person_id" in query_str
        assert "measurement.person_id" not in query_str
        assert "observation.person_id" not in query_str
        assert "condition_occurrence.person_id" not in query_str
        assert "drug_exposure.person_id" not in query_str
        assert "procedure_occurrence.person_id" not in query_str

    def test_non_death_varcat_does_not_query_death_table_even_when_enabled(
        self,
    ) -> None:
        """A Condition rule must not silently also check the death table's cause_concept_id."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(
            mock_db_manager, include_death=True, varcat="Condition"
        )

        builder.add_concept_constraint(12345)

        assert builder.death_query is None
        query_str = str(builder.build())
        assert "death.person_id" not in query_str

    def test_add_concept_constraint_applies_to_death_when_enabled(self) -> None:
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(
            mock_db_manager, include_death=True, varcat="Death"
        )

        builder.add_concept_constraint(12345)

        death_sql = str(
            builder.death_query.compile(compile_kwargs={"literal_binds": True})
        )
        assert "death.cause_concept_id = 12345" in death_sql

    def test_add_concept_constraint_does_not_apply_to_death_when_disabled(self) -> None:
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager, varcat="Death")

        builder.add_concept_constraint(12345)

        assert builder.death_query is None

    @patch(
        "hutch_bunny.core.solvers.rule_query_builders.SQLDialectHandler.get_year_difference"
    )
    def test_add_age_constraint_applies_to_death_when_enabled(
        self, mock_get_year_diff: Mock
    ) -> None:
        from sqlalchemy.sql.elements import literal_column

        mock_get_year_diff.return_value = literal_column("25")

        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(
            mock_db_manager, include_death=True, varcat="Death"
        )

        builder.add_age_constraint("20", "")

        death_sql = str(
            builder.death_query.compile(compile_kwargs={"literal_binds": True})
        )
        assert "25 >= 20" in death_sql

    def test_add_temporal_constraint_applies_to_death_when_enabled(self) -> None:
        fixed_now = datetime(2025, 8, 7, 12, 0, 0)
        relative_date = fixed_now + relativedelta(months=-1)
        expected_date_str = relative_date.strftime("%Y-%m-%d %H:%M:%S")

        with patch(
            "hutch_bunny.core.solvers.rule_query_builders.datetime"
        ) as mock_datetime:
            mock_datetime.now.return_value = fixed_now

            mock_db_manager = Mock()
            builder = OMOPRuleQueryBuilder(
                mock_db_manager, include_death=True, varcat="Death"
            )

            builder.add_temporal_constraint("", "1")

            death_sql = str(
                builder.death_query.compile(compile_kwargs={"literal_binds": True})
            )
            assert f"death.death_date >= '{expected_date_str}'" in death_sql

    def test_add_temporal_constraint_more_than_and_range_apply_to_death_when_enabled(self) -> None:
        """Test more than X months ago, and a range, are applied to death when enabled."""
        fixed_now = datetime(2025, 8, 7, 12, 0, 0)
        one_month_ago = (fixed_now + relativedelta(months=-1)).strftime("%Y-%m-%d %H:%M:%S")
        two_months_ago = (fixed_now + relativedelta(months=-2)).strftime("%Y-%m-%d %H:%M:%S")

        test_cases = [
            # (greater_than_time, less_than_time, expected sql parts)
            ("1", "", [f"death.death_date <= '{one_month_ago}'"]),
            ("1", "2", [f"death.death_date <= '{one_month_ago}'", f"death.death_date >= '{two_months_ago}'"]),
        ]

        with patch(
            "hutch_bunny.core.solvers.rule_query_builders.datetime"
        ) as mock_datetime:
            mock_datetime.now.return_value = fixed_now

            for greater_than_time, less_than_time, expected_sql_parts in test_cases:
                mock_db_manager = Mock()
                builder = OMOPRuleQueryBuilder(
                    mock_db_manager, include_death=True, varcat="Death"
                )

                builder.add_temporal_constraint(greater_than_time, less_than_time)

                death_sql = str(
                    builder.death_query.compile(compile_kwargs={"literal_binds": True})
                )
                for expected in expected_sql_parts:
                    assert expected in death_sql

    def test_build_after_adding_concept_constraint(self) -> None:
        """Test build after adding a concept constraint."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        concept_id = 12345
        builder.add_concept_constraint(concept_id)
        
        result = builder.build()
        compiled = result.compile(compile_kwargs={"literal_binds": True})
        query_str = str(compiled)
        
        assert str(concept_id) in query_str
        assert "condition_concept_id" in query_str
        assert "measurement_concept_id" in query_str
        assert "observation_concept_id" in query_str
        assert "drug_concept_id" in query_str

    def test_add_concept_constraint_applies_to_specimen_when_enabled(self) -> None:
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager, include_specimen=True)

        builder.add_concept_constraint(12345)

        specimen_sql = str(builder.specimen_query.compile(compile_kwargs={"literal_binds": True}))
        assert "specimen.specimen_concept_id = 12345" in specimen_sql

    def test_build_with_multiple_constraints(self) -> None:
        """Test build with multiple different constraints applied."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        builder.add_concept_constraint(12345)
        builder.add_numeric_range(5.0, 10.0)
        builder.add_temporal_constraint("6", "")  
        
        result = builder.build()
        compiled = result.compile(compile_kwargs={"literal_binds": True})
        query_str = str(compiled)

        assert "12345" in query_str  
        assert "BETWEEN" in query_str 
        assert "measurement_date" in query_str 
        assert "UNION" in query_str

    def test_build_maintains_union_structure(self) -> None:
        """Test that build always returns a UNION of exactly 4 queries."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        builder.add_concept_constraint(99999)
        builder.add_numeric_range(1.0, 100.0)
        
        result = builder.build()
        
        # Count UNION occurrences (should be 3 for 4 queries)
        query_str = str(result)
        union_count = query_str.count("UNION")
        
        # 4 queries connected by 3 UNIONs
        assert union_count == 4

    def test_location_varcat_produces_person_location_join(self) -> None:
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager, include_location=True, varcat="Location")

        query_str = str(builder.build())

        assert "person.person_id" in query_str
        assert "location" in query_str
        assert "location_id" in query_str
        assert "measurement.person_id" not in query_str
        assert "condition_occurrence.person_id" not in query_str
        assert "drug_exposure.person_id" not in query_str
        assert "observation.person_id" not in query_str
        assert "procedure_occurrence.person_id" not in query_str

    def test_location_varcat_empty_value_no_where_clause(self) -> None:
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager, include_location=True, varcat="Location")
        # No constraint added — empty secondary_modifier case
        query_str = str(builder.build())
        assert "location" in query_str
        assert "WHERE" not in query_str.upper()

    def test_location_varcat_disabled_by_default_excludes_location(self) -> None:
        """Location rules are silently excluded when the feature is disabled, same as specimen."""
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager, varcat="Location")

        query_str = str(builder.build())

        assert "location" not in query_str.lower()

    def test_location_varcat_explicitly_disabled_excludes_location(self) -> None:
        mock_db_manager = Mock()
        builder = OMOPRuleQueryBuilder(mock_db_manager, include_location=False, varcat="Location")

        query_str = str(builder.build())

        assert "location" not in query_str.lower()

    def test_haversine_radius_constraint_adds_where_clause(self) -> None:
        """add_haversine_radius_constraint adds distance and NULL guards to location_query."""
        mock_db_manager = Mock()
        mock_db_manager.engine.dialect.name = "duckdb"
        builder = OMOPRuleQueryBuilder(mock_db_manager, include_location=True, varcat="Location")

        builder.add_haversine_radius_constraint(51.5074, -0.1278, 5000.0)

        query_str = str(builder.build().compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True},
        ))
        assert "latitude" in query_str
        assert "longitude" in query_str
        assert "asin" in query_str.lower() or "sin" in query_str.lower()

    def test_haversine_radius_constraint_excludes_null_coords(self) -> None:
        """add_haversine_radius_constraint adds IS NOT NULL guards for lat and lon."""
        mock_db_manager = Mock()
        mock_db_manager.engine.dialect.name = "postgresql"
        builder = OMOPRuleQueryBuilder(mock_db_manager, include_location=True, varcat="Location")

        builder.add_haversine_radius_constraint(0.0, 0.0, 1000.0)

        query_str = str(builder.build())
        assert "IS NOT NULL" in query_str.upper() or "is not null" in query_str.lower()

    def test_haversine_radius_constraint_noop_when_not_location_varcat(self) -> None:
        """add_haversine_radius_constraint is a no-op when location_query is None."""
        mock_db_manager = Mock()
        mock_db_manager.engine.dialect.name = "postgresql"
        builder = OMOPRuleQueryBuilder(mock_db_manager)

        result = builder.add_haversine_radius_constraint(51.0, -0.1, 5000.0)

        assert result is builder  # fluent return
        assert "location" not in str(builder.build())

    def test_get_haversine_distance_unsupported_dialect_raises(self) -> None:
        """get_haversine_distance raises NotImplementedError for unsupported dialects."""
        from hutch_bunny.core.db.entities import Location
        engine = Mock()
        engine.dialect.name = "mysql"

        with pytest.raises(NotImplementedError, match="Unsupported database dialect"):
            SQLDialectHandler.get_haversine_distance(
                engine, 51.5, -0.1, Location.latitude, Location.longitude
            )


class TestPersonQueryConstraintBuilder: 
    @pytest.fixture
    def mock_db_manager(self) -> Mock:
        """Create a mock database manager."""
        mock = Mock()
        mock.engine = Mock()
        mock.engine.dialect = Mock()
        mock.engine.dialect.name = "postgresql"
        return mock

    @pytest.fixture
    def builder(self, mock_db_manager: Mock) -> PersonConstraintBuilder:
        """Create a PersonConstraintBuilder instance."""
        return PersonConstraintBuilder(mock_db_manager)

    def test_build_age_constraints_valid_range(
        self,
        builder: PersonConstraintBuilder
    ) -> None:
        """Test age constraints produce correct SQL for a given range."""
        rule = Mock()
        rule.min_value = 18.0
        rule.max_value = 65.0

        with patch("hutch_bunny.core.solvers.rule_query_builders.datetime") as mock_datetime:
            mock_datetime.now.return_value = datetime(2025, 8, 7, 12, 0, 0)
            constraints = builder._build_age_constraints(rule)

        # Expect 1 constraint with AND inside
        assert len(constraints) == 1

        compiled_sql = str(constraints[0].compile(compile_kwargs={"literal_binds": True}))

        # Age is calculated from the current year, not the DB
        assert "2025 - person.year_of_birth" in compiled_sql

        # Check both conditions are in the combined constraint
        assert f">= {rule.min_value}" in compiled_sql
        assert f"<= {rule.max_value}" in compiled_sql

    @pytest.mark.unit
    def test_build_age_constraints_with_exclusion(
        self,
        builder: PersonConstraintBuilder,
    ) -> None:
        """Test age exclusion negates the range constraint."""
        from hutch_bunny.core.rquest_models.rule import Rule

        rule = Rule(
            varname="AGE",
            varcat="Person",
            type_="NUM",
            operator="!=",
            value="18|65",
        )

        with patch(
            "hutch_bunny.core.solvers.rule_query_builders.datetime"
        ) as mock_datetime:
            mock_datetime.now.return_value = datetime(2025, 8, 7, 12, 0, 0)
            constraints = builder.build_constraints(rule, {})

        assert len(constraints) == 1
        compiled_sql = str(
            constraints[0].compile(compile_kwargs={"literal_binds": True})
        )
        assert compiled_sql == (
            "NOT (2025 - person.year_of_birth >= 18.0 "
            "AND 2025 - person.year_of_birth <= 65.0)"
        )

    @pytest.mark.unit
    def test_age_exclusion_filters_persons_outside_range(self) -> None:
        """Test AGE exclusion returns persons outside the range in AvailabilitySolver."""
        from sqlalchemy import create_engine

        from hutch_bunny.core.results_modifiers import results_modifiers
        from hutch_bunny.core.rquest_models.availability import AvailabilityQuery
        from hutch_bunny.core.solvers.availability_solver import AvailabilitySolver

        engine = create_engine("duckdb:///:memory:")
        with engine.begin() as conn:
            conn.execute(
                text(
                    "CREATE TABLE concept "
                    "(concept_id INTEGER PRIMARY KEY, domain_id VARCHAR)"
                )
            )
            conn.execute(
                text(
                    "CREATE TABLE person ("
                    "person_id INTEGER PRIMARY KEY, "
                    "gender_concept_id INTEGER, "
                    "year_of_birth INTEGER, "
                    "race_concept_id INTEGER, "
                    "ethnicity_concept_id INTEGER"
                    ")"
                )
            )
            # In 2025, birth years map to ages 15, 20, 25, 30, 45
            conn.execute(
                text(
                    "INSERT INTO person VALUES "
                    "(1, 8507, 2010, 0, 0), "
                    "(2, 8507, 2005, 0, 0), "
                    "(3, 8507, 2000, 0, 0), "
                    "(4, 8507, 1995, 0, 0), "
                    "(5, 8507, 1980, 0, 0)"
                )
            )

        db_client = Mock()
        db_client.engine = engine

        def run_query(oper: str) -> int:
            query = AvailabilityQuery.model_validate(
                {
                    "cohort": {
                        "groups": [
                            {
                                "rules": [
                                    {
                                        "varname": "AGE",
                                        "varcat": "Person",
                                        "type": "NUM",
                                        "oper": oper,
                                        "value": "20|30",
                                    }
                                ],
                                "rules_oper": "AND",
                            }
                        ],
                        "groups_oper": "AND",
                    },
                    "uuid": "test-uuid",
                    "owner": "user1",
                    "collection": "col1",
                    "protocol_version": "v2",
                    "char_salt": "salt",
                }
            )
            solver = AvailabilitySolver(db_client, query)
            with patch(
                "hutch_bunny.core.solvers.rule_query_builders.datetime"
            ) as mock_datetime:
                mock_datetime.now.return_value = datetime(2025, 8, 7, 12, 0, 0)
                return solver.solve_query(results_modifiers(0, 0))

        try:
            assert run_query("=") == 3
            assert run_query("!=") == 2
        finally:
            engine.dispose()

    def test_build_age_constraints_none_values(self, builder: PersonConstraintBuilder) -> None:
        """Directly test _build_age_constraints with None values."""
        rule = Mock()
        rule.min_value = None
        rule.max_value = 65.0
        
        result = builder._build_age_constraints(rule)
        
        assert result == []

    def test_build_gender_constraint_with_inclusion(self, builder: PersonConstraintBuilder) -> None:
        """Test gender inclusion produces correct SQL."""
        rule = Mock()
        rule.value = "8507"
        rule.operator = "="
        rule.greater_than_value=None
        rule.less_than_value=None

        result = builder._build_gender_constraint(rule, builder._build_age_constraint(rule))
        assert len(result) == 1
        compiled_sql = str(result[0].compile(compile_kwargs={"literal_binds": True}))
        assert compiled_sql == "person.gender_concept_id = 8507"
    
    def test_build_gender_constraint_with_exclusion(self, builder: PersonConstraintBuilder) -> None:
        """Test gender exclusion produces correct SQL."""
        rule = Mock()
        rule.value = "8532"
        rule.operator = "!="
        rule.greater_than_value = None
        rule.less_than_value = None

        result = builder._build_gender_constraint(rule, builder._build_age_constraint(rule))
        assert len(result) == 1
        compiled_sql = str(result[0].compile(compile_kwargs={"literal_binds": True}))
        assert compiled_sql == "person.gender_concept_id != 8532"

    def test_build_gender_constraint_directly_invalid_value(self, builder: PersonConstraintBuilder) -> None:
        """Directly test _build_gender_constraint with invalid value."""
        rule = Mock()
        rule.value = "not_a_number"
        rule.operator = "="
        rule.greater_than_value = None
        rule.less_than_value = None

        with pytest.raises(ValueError):
            builder._build_gender_constraint(rule, builder._build_age_constraint(rule))

    def test_build_race_constraint(self, builder: PersonConstraintBuilder) -> None:
        """Test race constraint for both inclusion and exclusion."""
        test_cases = [
            ("8516", "=", "person.race_concept_id = 8516"),
            ("8527", "!=", "person.race_concept_id != 8527"),
        ]

        for value, operator, expected_sql in test_cases:
            rule = Mock()
            rule.value = value
            rule.operator = operator
            rule.greater_than_value = None
            rule.less_than_value = None
            
            result = builder._build_race_constraint(rule, builder._build_age_constraint(rule))
            assert len(result) == 1
            compiled_sql = str(result[0].compile(compile_kwargs={"literal_binds": True}))
            assert compiled_sql == expected_sql
    
    def test_build_ethnicity_constraint(self, builder: PersonConstraintBuilder) -> None:
        """Test ethnicity constraint for both inclusion and exclusion."""
        test_cases = [
            ("8516", "=", "person.ethnicity_concept_id = 8516"),
            ("8527", "!=", "person.ethnicity_concept_id != 8527"),
        ]

        for value, operator, expected_sql in test_cases:
            rule = Mock()
            rule.value = value
            rule.operator = operator
            rule.greater_than_value = None
            rule.less_than_value = None

            result = builder._build_ethnicity_constraint(rule, builder._build_age_constraint(rule))
            assert len(result) == 1
            compiled_sql = str(result[0].compile(compile_kwargs={"literal_binds": True}))
            assert compiled_sql == expected_sql

    def test_build_age_constraint_bounds(self, builder: PersonConstraintBuilder) -> None:
        """Test each set bound of an AGE time becomes its own constraint."""
        test_cases = [
            ("50", "", [">= 50"]),
            ("", "50", ["<= 50"]),
            ("18", "65", [">= 18", "<= 65"]),
        ]

        for greater_than_value, less_than_value, expected_sql_parts in test_cases:
            rule = Mock()
            rule.time_category = "AGE"
            rule.greater_than_value = greater_than_value
            rule.less_than_value = less_than_value

            result = builder._build_age_constraint(rule)
            assert len(result) == len(expected_sql_parts)
            for constraint, expected in zip(result, expected_sql_parts):
                compiled_sql = str(constraint.compile(compile_kwargs={"literal_binds": True}))
                assert "person.year_of_birth" in compiled_sql
                assert expected in compiled_sql

    def test_build_age_constraint_ignores_time_category(self, builder: PersonConstraintBuilder) -> None:
        """Test a TIME constraint on a Person rule is not treated as an age."""
        test_cases = [
            ("", "6"),
            ("6", ""),
        ]

        for greater_than_value, less_than_value in test_cases:
            rule = Mock()
            rule.time_category = "TIME"
            rule.greater_than_value = greater_than_value
            rule.less_than_value = less_than_value

            result = builder._build_age_constraint(rule)
            assert result == []

    def test_build_age_constraint_empty_bounds(self, builder: PersonConstraintBuilder) -> None:
        """Test an AGE time with empty bounds (e.g. "|:AGE:Y") returns no constraint instead of crashing."""
        rule = Mock()
        rule.time_category = "AGE"
        rule.greater_than_value = ""
        rule.less_than_value = ""

        assert builder._build_age_constraint(rule) == []

    def test_build_gender_constraint_with_age_range(self, builder: PersonConstraintBuilder) -> None:
        """Test gender combined with both age bounds keeps both bounds."""
        rule = Mock()
        rule.value = "8507"
        rule.operator = "="
        rule.time_category = "AGE"
        rule.greater_than_value = "18"
        rule.less_than_value = "65"

        result = builder._build_gender_constraint(rule, builder._build_age_constraint(rule))

        assert len(result) == 1
        compiled_sql = str(result[0].compile(compile_kwargs={"literal_binds": True}))
        assert "person.gender_concept_id = 8507" in compiled_sql
        assert ">= 18" in compiled_sql
        assert "<= 65" in compiled_sql

    def test_build_race_constraint_with_age_range(self, builder: PersonConstraintBuilder) -> None:
        """Test race combined with both age bounds keeps both bounds."""
        rule = Mock()
        rule.value = "8516"
        rule.operator = "="
        rule.time_category = "AGE"
        rule.greater_than_value = "18"
        rule.less_than_value = "65"

        result = builder._build_race_constraint(rule, builder._build_age_constraint(rule))

        assert len(result) == 1
        compiled_sql = str(result[0].compile(compile_kwargs={"literal_binds": True}))
        assert "person.race_concept_id = 8516" in compiled_sql
        assert ">= 18" in compiled_sql
        assert "<= 65" in compiled_sql

    def test_build_ethnicity_constraint_with_age_range(self, builder: PersonConstraintBuilder) -> None:
        """Test ethnicity combined with both age bounds keeps both bounds."""
        rule = Mock()
        rule.value = "8516"
        rule.operator = "="
        rule.time_category = "AGE"
        rule.greater_than_value = "18"
        rule.less_than_value = "65"

        result = builder._build_ethnicity_constraint(rule, builder._build_age_constraint(rule))

        assert len(result) == 1
        compiled_sql = str(result[0].compile(compile_kwargs={"literal_binds": True}))
        assert "person.ethnicity_concept_id = 8516" in compiled_sql
        assert ">= 18" in compiled_sql
        assert "<= 65" in compiled_sql

    @pytest.mark.parametrize(
        "rule_setup, expected_sql_parts",
            [
                # Age rule (min/max)
                (
                    {"varname": "AGE", "min_value": 18.0, "max_value": 65.0},
                    ["person.year_of_birth", ">=", "18.0"]
                ),
                # Gender inclusion
                (
                    {"type": "gender", "value": "8507", "operator": "="},
                    ["person.gender_concept_id = 8507"]
                ),
                # Race exclusion
                (
                    {"type": "race", "value": "8527", "operator": "!="},
                    ["person.race_concept_id != 8527"]
                ),
                # Ethnicity inclusion
                (
                    {"type": "ethnicity", "value": "8100", "operator": "="},
                    ["person.ethnicity_concept_id = 8100"]
                ),
            ]
    )
    def test_build_constraints_single_rule(
        self, 
        rule_setup: dict[str, str | float], 
        expected_sql_parts: list[str], 
        builder: PersonConstraintBuilder
    ) -> None:
        """Test build_constraints returns correct SQL for a single rule type."""
        rule = Mock(**rule_setup)
        rule.greater_than_value = None
        rule.less_than_value = None

        concepts = {
            "8507": "Gender", 
            "8527": "Race", 
            "8100": "Ethnicity"
        }

        constraints = builder.build_constraints(rule, concepts)

        assert isinstance(constraints, list)
        assert len(constraints) >= 1

        compiled_sql = str(constraints[0].compile(compile_kwargs={"literal_binds": True}))

        # Check expected SQL fragments or exact match
        for part in expected_sql_parts:
            assert part in compiled_sql
