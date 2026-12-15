namespace OmniResourceSuite.Messaging.CodeGen;

public static class Program
{
    public static Task Main(string[] args) =>
        new CodeGenerationRunner().RunAsync(GeneratorOptions.FromArgs(args));
}
