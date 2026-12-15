using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using NJsonSchema.CodeGeneration.CSharp;

namespace OmniResourceSuite.Messaging.CodeGen;

public static class ValidatorEmitter
{
    private const string ValidatorNamespaceSuffix = ".Events.Validation";

    public static IReadOnlyCollection<string> EmitValidators(ContextPlan context, CSharpTypeResolver resolver, ISet<string> emittedTypes)
    {
        var validators = new List<string>();

        foreach (var schema in context.Schemas.Where(schema => !schema.IsExternal))
        {
            if (!emittedTypes.Contains(schema.Name)) continue;
            var validatorCode = EmitValidator(schema, context.Namespace, context.Schemas);
            if (!string.IsNullOrWhiteSpace(validatorCode))
                validators.Add(validatorCode);
        }

        return validators;
    }

    private static string EmitValidator(
        SchemaPlan schema,
        string sourceNamespace,
        IReadOnlyCollection<SchemaPlan> contextSchemas)
    {
        var typeName = schema.Name;
        var validatorName = typeName + "Validator";

        var baseValidators = CollectBaseValidators(schema, contextSchemas);
        var properties = CollectProperties(schema.Schema, contextSchemas);

        var builder = new StringBuilder();
        builder.AppendLine($"namespace {ResolveValidatorNamespace(schema, sourceNamespace)}");
        builder.AppendLine("{");
        builder.AppendLine($"    public sealed class {validatorName} : FluentValidation.AbstractValidator<global::{sourceNamespace}.{typeName}>");
        builder.AppendLine("    {");
        builder.AppendLine($"        public {validatorName}()");
        builder.AppendLine("        {");

        builder.AppendLine("            RuleLevelCascadeMode = FluentValidation.CascadeMode.Stop;\n");

        foreach (var baseValidator in baseValidators)
            builder.AppendLine($"            Include(new {baseValidator}());");

        foreach (var property in properties)
        {
            var rule = BuildRule(property);
            if (!string.IsNullOrWhiteSpace(rule))
                builder.AppendLine(rule);
        }

        if (HasScopeTenantInvariant(schema.Schema))
            builder.AppendLine("            RuleFor(x => x).Must(x => string.Equals(x.ScopeKind.ToString(), \"Platform\", global::System.StringComparison.Ordinal) ? x.TenantId is null : string.Equals(x.ScopeKind.ToString(), \"Tenant\", global::System.StringComparison.Ordinal) && x.TenantId.HasValue).WithMessage(\"TenantId must be absent for Platform scope and present for Tenant scope.\");");

        builder.AppendLine("        }");
        builder.AppendLine("    }");
        builder.AppendLine("}");

        return builder.ToString();
    }

    private static bool HasScopeTenantInvariant(JsonObject schema)
    {
        var candidates = new Stack<JsonObject>();
        candidates.Push(schema);
        while (candidates.TryPop(out var candidate))
        {
            if (candidate.TryGetPropertyValue("x-omni-scope-tenant-invariant", out var node)
                && bool.TryParse(node?.ToString(), out var enabled)
                && enabled)
                return true;

            if (candidate["allOf"] is JsonArray allOf)
                foreach (var child in allOf.OfType<JsonObject>())
                    candidates.Push(child);
        }

        return false;
    }

    private static IReadOnlyCollection<string> CollectBaseValidators(SchemaPlan schema, IReadOnlyCollection<SchemaPlan> contextSchemas)
    {
        var baseValidators = new HashSet<string>(StringComparer.Ordinal);
        var allOf = schema.Schema["allOf"];
        if (allOf is JsonArray allOfArray)
            foreach (var item in allOfArray.OfType<JsonObject>())
            {
                if (!item.TryGetPropertyValue("$ref", out var reference) || reference is not JsonValue value)
                    continue;

                var typeName = AsyncApiReferenceUtilities.ExtractDefinitionName(value.GetValue<string>());
                if (string.IsNullOrWhiteSpace(typeName))
                    continue;

                var referencedSchema = contextSchemas.FirstOrDefault(candidate => string.Equals(candidate.Name, typeName, StringComparison.Ordinal));
                baseValidators.Add(ResolveValidatorTypeName(typeName, referencedSchema));
            }

        return baseValidators;
    }

    private static IReadOnlyCollection<PropertyPlan> CollectProperties(JsonObject schema, IReadOnlyCollection<SchemaPlan> contextSchemas)
    {
        var properties = new List<PropertyPlan>();
        CollectPropertiesRecursive(schema, properties, ExtractRequiredProperties(schema), contextSchemas);
        return properties;
    }

    private static void CollectPropertiesRecursive(
        JsonObject schema,
        ICollection<PropertyPlan> accumulator,
        ISet<string> requiredProperties,
        IReadOnlyCollection<SchemaPlan> contextSchemas)
    {
        if (schema.TryGetPropertyValue("properties", out var propertiesNode) && propertiesNode is JsonObject properties)
            foreach (var property in properties)
            {
                if (property.Value is not JsonObject propertySchema) continue;

                var plan = BuildPropertyPlan(property.Key, propertySchema, requiredProperties.Contains(property.Key), contextSchemas);
                if (plan is not null)
                    accumulator.Add(plan);
            }

        if (schema.TryGetPropertyValue("allOf", out var allOfNode) && allOfNode is JsonArray allOfArray)
            foreach (var candidate in allOfArray.OfType<JsonObject>())
                CollectPropertiesRecursive(candidate, accumulator, ExtractRequiredProperties(candidate), contextSchemas);
    }

    private static PropertyPlan? BuildPropertyPlan(
        string propertyName,
        JsonObject propertySchema,
        bool isRequired,
        IReadOnlyCollection<SchemaPlan> contextSchemas)
    {
        var referencedTypeName = ResolveReferencedTypeName(propertySchema);
        var referencedSchema = ResolveReferencedSchema(referencedTypeName, contextSchemas);
        var typeName = AsyncApiReferenceUtilities.ReadString(propertySchema, "type");
        var format = AsyncApiReferenceUtilities.ReadString(propertySchema, "format");
        var isNullable = ResolveNullable(propertySchema);
        var pascalName = NameFormatter.ToPascalCase(propertyName);
        var isEnum = IsEnum(propertySchema, referencedSchema);
        var nestedValidatorType = referencedSchema is not null
                                  && !isEnum
                                  && IsObjectSchema(referencedSchema.Schema)
            ? ResolveValidatorTypeName(referencedSchema.Name, referencedSchema)
            : null;
        var minimum = ExtractMinimum(propertySchema);
        var (exclusiveMinimum, isExclusiveMinimum) = ResolveExclusiveMinimum(propertySchema);
        var maximum = ExtractMaximum(propertySchema);
        var (exclusiveMaximum, isExclusiveMaximum) = ResolveExclusiveMaximum(propertySchema);
        var maxLength = ExtractMaxLength(propertySchema);
        var minLength = ExtractMinLength(propertySchema);
        var constant = ExtractString(propertySchema, "const");
        var pattern = ExtractString(propertySchema, "pattern");

        return new PropertyPlan(
            pascalName,
            referencedTypeName,
            typeName,
            format,
            isRequired,
            isNullable,
            isEnum,
            nestedValidatorType,
            minimum,
            exclusiveMinimum,
            isExclusiveMinimum,
            maximum,
            exclusiveMaximum,
            isExclusiveMaximum,
            maxLength,
            minLength,
            constant,
            pattern);
    }

    private static bool ResolveNullable(JsonObject propertySchema)
    {
        if (propertySchema.TryGetPropertyValue("nullable", out var nullableNode) && nullableNode is JsonValue nullableValue && nullableValue.TryGetValue<bool>(out var nullable))
            return nullable;

        if (propertySchema.TryGetPropertyValue("type", out var typeNode) && typeNode is JsonArray typeArray)
            return typeArray
                .OfType<JsonValue>()
                .Any(value => string.Equals(value.GetValue<string>(), "null", StringComparison.OrdinalIgnoreCase));

        return false;
    }

    private static string? ResolveReferencedTypeName(JsonObject propertySchema)
    {
        if (propertySchema.TryGetPropertyValue("$ref", out var referenceNode) && referenceNode is JsonValue referenceValue)
            return AsyncApiReferenceUtilities.ExtractDefinitionName(referenceValue.GetValue<string>());

        if (propertySchema.TryGetPropertyValue("allOf", out var allOfNode) && allOfNode is JsonArray allOfArray)
            foreach (var candidate in allOfArray.OfType<JsonObject>())
                if (ResolveReferencedTypeName(candidate) is { } referencedTypeName)
                    return referencedTypeName;

        return null;
    }

    private static SchemaPlan? ResolveReferencedSchema(
        string? referencedTypeName,
        IReadOnlyCollection<SchemaPlan> contextSchemas)
    {
        if (string.IsNullOrWhiteSpace(referencedTypeName))
            return null;

        return contextSchemas.FirstOrDefault(candidate =>
            string.Equals(candidate.Name, referencedTypeName, StringComparison.Ordinal));
    }

    private static bool IsObjectSchema(JsonObject schema) =>
        string.Equals(
            AsyncApiReferenceUtilities.ReadString(schema, "type"),
            "object",
            StringComparison.OrdinalIgnoreCase)
        || schema["properties"] is JsonObject
        || schema["allOf"] is JsonArray;

    private static ISet<string> ExtractRequiredProperties(JsonObject schema)
    {
        if (schema.TryGetPropertyValue("required", out var requiredNode) && requiredNode is JsonArray requiredArray)
        {
            var required = requiredArray
                .OfType<JsonValue>()
                .Select(value => value.GetValue<string>())
                .Where(value => !string.IsNullOrWhiteSpace(value))
                .ToHashSet(StringComparer.Ordinal);

            return required;
        }

        return new HashSet<string>(StringComparer.Ordinal);
    }

    private static string? BuildRule(PropertyPlan property)
    {
        var nullableNestedProperty = property.NestedValidatorType is not null
                                     && (property.IsNullable || !property.IsRequired);
        var propertyAccess = nullableNestedProperty
            ? $"x.{property.Name}!"
            : $"x.{property.Name}";
        var builder = new StringBuilder($"            RuleFor(x => {propertyAccess})");
        var hasRules = false;

        void AppendRule(string rule)
        {
            builder.Append(rule);
            hasRules = true;
        }

        if (property.IsEnum)
            AppendRule(".IsInEnum()");
        else if (IsGuidLike(property))
        {
            if (property.IsRequired)
                AppendRule(".NotEmpty()");
        }
        else if (IsDateTimeLike(property))
        {
            if (property.IsRequired)
                AppendRule(".NotEmpty()");
        }
        else if (string.Equals(property.SchemaType, "string", StringComparison.OrdinalIgnoreCase))
        {
            if (property.IsRequired)
                AppendRule(".NotEmpty()");

            if (property.MaxLength is not null)
                AppendRule($".MaximumLength({property.MaxLength.Value})");

            if (property.MinLength is not null)
                AppendRule($".MinimumLength({property.MinLength.Value})");

            if (property.Constant is not null)
                AppendRule($".Equal({FormatString(property.Constant)})");

            if (property.Pattern is not null)
                AppendRule($".Matches({FormatString(property.Pattern)})");
        }

        else if (IsNumeric(property))
        {
            var numericRule = BuildNumericRule(property);
            if (!string.IsNullOrWhiteSpace(numericRule))
                AppendRule(numericRule);
        }

        if (!property.IsNullable && property.IsRequired && !hasRules)
            AppendRule(".NotNull()");

        if (property.NestedValidatorType is not null)
        {
            AppendRule($".SetValidator(new {property.NestedValidatorType}())");
            if (nullableNestedProperty)
                builder.Append($".When(x => x.{property.Name} is not null)");
        }

        return hasRules ? builder.Append(';').ToString() : null;
    }

    private static bool IsGuidLike(PropertyPlan property) =>
        string.Equals(property.SchemaFormat, "uuid", StringComparison.OrdinalIgnoreCase)
        || string.Equals(property.ClrType, "System.Guid", StringComparison.Ordinal)
        || string.Equals(property.ClrType, "Guid", StringComparison.Ordinal);

    private static bool IsDateTimeLike(PropertyPlan property) =>
        string.Equals(property.SchemaFormat, "date-time", StringComparison.OrdinalIgnoreCase)
        || string.Equals(property.ClrType, "System.DateTimeOffset", StringComparison.Ordinal)
        || string.Equals(property.ClrType, "DateTimeOffset", StringComparison.Ordinal)
        || string.Equals(property.ClrType, "System.DateTime", StringComparison.Ordinal)
        || string.Equals(property.ClrType, "DateTime", StringComparison.Ordinal);

    private static bool IsNumeric(PropertyPlan property) =>
        string.Equals(property.SchemaType, "integer", StringComparison.OrdinalIgnoreCase)
        || string.Equals(property.SchemaType, "number", StringComparison.OrdinalIgnoreCase)
        || string.Equals(property.ClrType, "int", StringComparison.OrdinalIgnoreCase)
        || string.Equals(property.ClrType, "System.Int32", StringComparison.Ordinal)
        || string.Equals(property.ClrType, "long", StringComparison.OrdinalIgnoreCase)
        || string.Equals(property.ClrType, "System.Int64", StringComparison.Ordinal)
        || string.Equals(property.ClrType, "decimal", StringComparison.OrdinalIgnoreCase)
        || string.Equals(property.ClrType, "System.Decimal", StringComparison.Ordinal)
        || string.Equals(property.ClrType, "double", StringComparison.OrdinalIgnoreCase)
        || string.Equals(property.ClrType, "System.Double", StringComparison.Ordinal)
        || string.Equals(property.ClrType, "float", StringComparison.OrdinalIgnoreCase)
        || string.Equals(property.ClrType, "System.Single", StringComparison.Ordinal);

    private sealed record PropertyPlan(
        string Name,
        string? ClrType,
        string? SchemaType,
        string? SchemaFormat,
        bool IsRequired,
        bool IsNullable,
        bool IsEnum,
        string? NestedValidatorType,
        double? Minimum,
        double? ExclusiveMinimum,
        bool IsExclusiveMinimum,
        double? Maximum,
        double? ExclusiveMaximum,
        bool IsExclusiveMaximum,
        int? MaxLength,
        int? MinLength,
        string? Constant,
        string? Pattern);

    private static bool IsEnum(JsonObject propertySchema, SchemaPlan? referencedSchema)
    {
        if (propertySchema.TryGetPropertyValue("enum", out var enumNode) && enumNode is JsonArray { Count: > 0 })
            return true;

        return referencedSchema?.Schema.TryGetPropertyValue("enum", out var referencedEnum) == true
               && referencedEnum is JsonArray { Count: > 0 };
    }

    private static string ResolveValidatorNamespace(SchemaPlan schema, string modelNamespace) =>
        $"{schema.ValidatorContextNamespace ?? modelNamespace}{ValidatorNamespaceSuffix}";

    private static string ResolveValidatorTypeName(string typeName, SchemaPlan? referencedSchema) =>
        referencedSchema?.ExternalNamespace is { } externalNamespace
            ? $"global::{ResolveValidatorNamespace(referencedSchema, externalNamespace)}.{typeName}Validator"
            : $"{typeName}Validator";

    private static string BuildNumericRule(PropertyPlan property)
    {
        var builder = new StringBuilder();

        if (property.ExclusiveMinimum is not null)
            builder.Append($".GreaterThan({FormatNumber(property.ExclusiveMinimum.Value, property)})");
        else if (property.IsExclusiveMinimum && property.Minimum is not null)
            builder.Append($".GreaterThan({FormatNumber(property.Minimum.Value, property)})");
        else if (property.Minimum is not null)
            builder.Append($".GreaterThanOrEqualTo({FormatNumber(property.Minimum.Value, property)})");

        if (property.ExclusiveMaximum is not null)
            builder.Append($".LessThan({FormatNumber(property.ExclusiveMaximum.Value, property)})");
        else if (property.IsExclusiveMaximum && property.Maximum is not null)
            builder.Append($".LessThan({FormatNumber(property.Maximum.Value, property)})");
        else if (property.Maximum is not null)
            builder.Append($".LessThanOrEqualTo({FormatNumber(property.Maximum.Value, property)})");

        return builder.ToString();
    }

    private static int? ExtractMaxLength(JsonObject propertySchema)
    {
        if (propertySchema.TryGetPropertyValue("maxLength", out var maxLengthNode) && maxLengthNode is JsonValue maxLengthValue)
            return ExtractInteger(maxLengthValue);

        return null;
    }

    private static int? ExtractMinLength(JsonObject propertySchema)
    {
        if (propertySchema.TryGetPropertyValue("minLength", out var minLengthNode) && minLengthNode is JsonValue minLengthValue)
            return ExtractInteger(minLengthValue);

        return null;
    }

    private static double? ExtractMinimum(JsonObject propertySchema)
    {
        if (propertySchema.TryGetPropertyValue("minimum", out var minimumNode) && minimumNode is JsonValue minimumValue)
            return ExtractNumber(minimumValue);

        return null;
    }

    private static double? ExtractMaximum(JsonObject propertySchema)
    {
        if (propertySchema.TryGetPropertyValue("maximum", out var maximumNode) && maximumNode is JsonValue maximumValue)
            return ExtractNumber(maximumValue);

        return null;
    }

    private static (double? Value, bool IsBooleanTrue) ResolveExclusiveMinimum(JsonObject propertySchema)
    {
        if (propertySchema.TryGetPropertyValue("exclusiveMinimum", out var exclusiveNode)
            && exclusiveNode is JsonValue exclusiveValue)
        {
            if (ExtractNumber(exclusiveValue) is { } numericExclusive)
                return (numericExclusive, false);

            if (exclusiveValue.TryGetValue<bool>(out var exclusiveBool) && exclusiveBool)
                return (null, true);
        }

        return (null, false);
    }

    private static (double? Value, bool IsBooleanTrue) ResolveExclusiveMaximum(JsonObject propertySchema)
    {
        if (propertySchema.TryGetPropertyValue("exclusiveMaximum", out var exclusiveNode)
            && exclusiveNode is JsonValue exclusiveValue)
        {
            if (ExtractNumber(exclusiveValue) is { } numericExclusive)
                return (numericExclusive, false);

            if (exclusiveValue.TryGetValue<bool>(out var exclusiveBool) && exclusiveBool)
                return (null, true);
        }

        return (null, false);
    }

    private static string FormatNumber(double value, PropertyPlan property)
    {
        var literal = value.ToString(CultureInfo.InvariantCulture);

        if (string.Equals(property.SchemaFormat, "decimal", StringComparison.OrdinalIgnoreCase)
            || string.Equals(property.ClrType, "decimal", StringComparison.OrdinalIgnoreCase)
            || string.Equals(property.ClrType, "System.Decimal", StringComparison.Ordinal))
            return $"{literal}m";

        if (string.Equals(property.SchemaFormat, "float", StringComparison.OrdinalIgnoreCase)
            || string.Equals(property.ClrType, "float", StringComparison.OrdinalIgnoreCase)
            || string.Equals(property.ClrType, "System.Single", StringComparison.Ordinal))
            return $"{literal}f";

        return literal;
    }

    private static string FormatString(string value) => JsonSerializer.Serialize(value);

    private static string? ExtractString(JsonObject propertySchema, string propertyName)
    {
        if (propertySchema.TryGetPropertyValue(propertyName, out var node)
            && node is JsonValue value
            && value.TryGetValue<string>(out var text))
            return text;

        return null;
    }

    private static double? ExtractNumber(JsonValue value)
    {
        if (value.TryGetValue<double>(out var doubleValue))
            return doubleValue;

        if (value.TryGetValue<decimal>(out var decimalValue))
            return (double)decimalValue;

        if (value.TryGetValue<long>(out var longValue))
            return longValue;

        if (value.TryGetValue<int>(out var intValue))
            return intValue;

        return double.TryParse(value.ToString(), NumberStyles.Any, CultureInfo.InvariantCulture, out var parsed)
            ? parsed
            : null;
    }

    private static int? ExtractInteger(JsonValue value)
    {
        if (ExtractNumber(value) is not { } numeric) return null;

        return (int)Math.Round(numeric);
    }
}
