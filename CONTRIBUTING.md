# Contributing to London Data Integration Platform

Thank you for your interest in contributing to this project! This document provides guidelines for contributing to the London Data Integration Platform.

## Development Setup

### Prerequisites
- Python 3.11+
- Docker and Colima
- Apache Airflow 2.10.3
- Snowflake account access

### Local Development
1. Fork the repository
2. Clone your fork locally
3. Follow the setup instructions in the main README
4. Create a new branch for your feature: `git checkout -b feature/your-feature-name`

## Code Standards

### Python Code Style
- Follow PEP 8 guidelines
- Use type hints where appropriate
- Include comprehensive docstrings for functions and classes
- Maximum line length: 100 characters

### Airflow DAGs
- Use TaskFlow API (@task decorators) for new tasks
- Include comprehensive error handling
- Add detailed task documentation
- Follow the established naming conventions

### Database Schema
- Follow dimensional modeling best practices
- Include proper primary and foreign key constraints
- Add audit columns (src_created_at, src_updated_at) to all tables
- Use consistent naming conventions

## Connector Usage

### SnowflakeDWH Connector
All data operations should use the SnowflakeDWH connector methods:

- **Bulk Operations**: Use `merge_dataframe()` for UPSERT operations
- **Complex Merges**: Use `execute_custom_merge()` for sophisticated logic
- **Data Retrieval**: Use `query_to_pandas()` for DataFrame-based analysis
- **Bulk Loading**: Use `pandas_to_dwh()` for high-volume inserts

### Error Handling
- Always include proper exception handling
- Log meaningful error messages
- Use Airflow's built-in retry mechanisms
- Implement graceful degradation where possible

## Testing

### Unit Tests
- Write unit tests for all custom functions
- Use pytest framework
- Include both positive and negative test cases
- Mock external API calls

### Integration Tests
- Test end-to-end pipeline functionality
- Validate data quality and consistency
- Test cross-pipeline referential integrity

## Documentation

### Code Documentation
- Include comprehensive docstrings
- Document complex business logic
- Add inline comments for unclear code sections

### README Updates
- Update relevant README files for new features
- Include examples and usage patterns
- Document any new configuration requirements

## Pull Request Process

1. **Branch Naming**: Use descriptive branch names (`feature/add-weather-alerts`, `fix/connection-timeout`)

2. **Commit Messages**: Write clear, concise commit messages following conventional commits format

3. **Testing**: Ensure all tests pass and add new tests for new functionality

4. **Documentation**: Update documentation as needed

5. **Review**: Request review from maintainers

## Pipeline Development Guidelines

### New Pipeline Creation
When adding new pipelines:

1. **Location Integration**: Ensure integration with the DIM_LOCATIONS dimension (location_id=1 for London)
2. **Dimensional Design**: Follow proper dimensional modeling principles
3. **Bulk Processing**: Use SnowflakeDWH connector methods for optimal performance
4. **Error Handling**: Implement comprehensive error handling and logging
5. **Documentation**: Create detailed README in the dags/ directory

### API Integration
- Store all credentials in Airflow Variables
- Implement proper rate limiting and retry logic
- Include comprehensive error handling
- Log API response metadata for troubleshooting

### Data Quality
- Implement data validation at ingestion
- Add data quality checks in pipelines
- Monitor for anomalies and missing data
- Maintain audit trails for all data changes

## Performance Considerations

### Database Operations
- Use bulk operations instead of row-by-row processing
- Leverage staging tables for large datasets
- Optimize queries for Snowflake's architecture
- Monitor query performance and resource usage

### Memory Usage
- Process data in chunks for large datasets
- Clean up temporary DataFrames
- Use appropriate data types to minimize memory usage

## Security Guidelines

### Credential Management
- Never commit credentials or API keys
- Use Airflow Variables for all secrets
- Rotate credentials regularly
- Follow principle of least privilege

### Data Privacy
- Handle personal data according to GDPR guidelines
- Implement data retention policies
- Log access to sensitive data

## Getting Help

- Check existing issues before creating new ones
- Provide detailed information when reporting bugs
- Include relevant logs and error messages
- Tag maintainers for urgent issues

## Code Review Checklist

Before submitting a PR, ensure:

- [ ] Code follows established patterns and conventions
- [ ] All tests pass
- [ ] Documentation is updated
- [ ] No credentials are committed
- [ ] Error handling is comprehensive
- [ ] Performance impact is considered
- [ ] Database changes follow dimensional modeling principles

Thank you for contributing to the London Data Integration Platform!