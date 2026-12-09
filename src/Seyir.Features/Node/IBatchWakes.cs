using Seyir.Core;
using Seyir.Core.Flows;

namespace Seyir.Features.Node;

/// <summary>
/// Batch işlerinin yürütücüsü (bkz. <c>Seyir.Features.Batch.BatchRunner</c>): cell'in alarm işleyicisi bir batch işinin
/// güncel uyanmasını işleyince çağrılır. Yürütücü o iş için bu düğümde çalışmıyorsa başlar; cell bırakılınca
/// (<paramref name="cellToken"/>) durur.
/// </summary>
public interface IBatchWakes
{
    void Wake(FlowEngine engine, FlowRef flow, CancellationToken cellToken);
}
