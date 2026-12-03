using Seyir.Ui.Services;

namespace Seyir.Sdk.Tests;

/// <summary>Komut paleti (arama, son açılanlar) ve CLI komutları (saf).</summary>
public sealed class UiPaletteTests
{
    private static readonly UiOptions Options = new() { CliAddress = "localhost:7233" };

    [Fact]
    public void Search_folds_turkish_letters_and_matches_every_word()
    {
        var items = Palette.Items("default", [], [], "calis");
        Assert.Contains(items, i => i.Title == "Workflow'lar: Çalışıyor");
        Assert.Equal("Git", items[0].Group); // eşleşen sayfa varsa önce o, kimlik olarak açma önerileri sonra
        Assert.Equal("Aç", items[^1].Group);

        Assert.Contains(Palette.Items("default", [], [], "workflowlar hata"), i => i.Href is { } h && h.Contains("status=Failed", StringComparison.Ordinal));
        Assert.Equal("Küme", Assert.Single(Palette.Filter(Palette.Items("default", [], [], ""), "kume")).Title);
    }

    [Fact]
    public void An_id_that_matches_nothing_is_offered_to_open()
    {
        var items = Palette.Items("orders", ["default", "orders"], [], "invoice-42");
        Assert.All(items, i => Assert.Equal("Aç", i.Group));
        Assert.Equal(Links.Workflow("orders", "invoice-42", ""), items[0].Href);
        Assert.Contains(items, i => i.Href == Links.TaskQueue("orders", "invoice-42"));
    }

    [Fact]
    public void Empty_query_lists_recent_workflows_namespaces_and_settings()
    {
        var recent = new RecentWorkflow[] { new("default", "pay-1", "r1", "Payment") };
        var items = Palette.Items("default", ["default", "orders"], recent, "");
        Assert.Equal(("Son açılanlar", "pay-1", Links.Workflow("default", "pay-1", "r1")), (items[0].Group, items[0].Title, items[0].Href));
        Assert.Contains(items, i => i.Group == "Namespace değiştir" && i.Title == "orders");
        Assert.DoesNotContain(items, i => i.Group == "Namespace değiştir" && i.Title == "default");
        Assert.Contains(items, i => i.Action == "theme:dark");
    }

    [Fact]
    public void Remembering_moves_a_workflow_to_the_front_and_keeps_the_list_short()
    {
        IReadOnlyList<RecentWorkflow> list = [];
        for (int i = 0; i < 12; i++)
        {
            list = Palette.Remember(list, new("default", $"wf-{i}", "r", "T"));
        }
        list = Palette.Remember(list, new("default", "wf-5", "r2", "T"));
        Assert.Equal(Palette.MaxRecent, list.Count);
        Assert.Equal(("wf-5", "r2"), (list[0].Id, list[0].Run));
        Assert.Single(list, r => r.Id == "wf-5");
    }

    [Fact]
    public void Cli_commands_carry_the_address_and_quote_for_the_shell()
    {
        Assert.Equal("plain-id_1.2", CliCommands.Quote("plain-id_1.2"));
        Assert.Equal("'it'\\''s here'", CliCommands.Quote("it's here"));
        Assert.Equal("''", CliCommands.Quote(""));

        var running = CliCommands.ForWorkflow(Options, "default", "order 7", "run-1", running: true);
        Assert.Equal("temporal workflow describe --workflow-id 'order 7' --run-id run-1 --namespace default --address localhost:7233", running[0].Text);
        Assert.Contains(running, c => c.Text.StartsWith("temporal workflow show", StringComparison.Ordinal) && c.Text.Contains("--follow", StringComparison.Ordinal));
        Assert.Contains(running, c => c.Text.StartsWith("temporal workflow terminate", StringComparison.Ordinal));
        var closed = CliCommands.ForWorkflow(Options, "default", "order-7", "run-1", running: false);
        Assert.DoesNotContain(closed, c => c.Text.Contains("terminate", StringComparison.Ordinal) || c.Text.Contains("--follow", StringComparison.Ordinal));
        Assert.Contains(closed, c => c.Text.Contains("workflow reset", StringComparison.Ordinal));

        var list = CliCommands.ForWorkflowList(Options with { CliTls = true }, "default", "ExecutionStatus = 'Running'");
        Assert.Equal("temporal workflow list --query 'ExecutionStatus = '\\''Running'\\''' --namespace default --address localhost:7233 --tls", list[0].Text);
        Assert.Equal("temporal workflow count --namespace default", CliCommands.ForWorkflowList(new UiOptions(), "default", null)[1].Text);
    }
}
