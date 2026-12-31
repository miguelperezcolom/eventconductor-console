package io.mateu.ecconsole.ui;

import io.mateu.uidl.annotations.*;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Service;

@Service
@Scope("prototype")
@UI("")
@Title("")
@PageTitle("EventConductor console")
@PageWidth(PageWidthStyle.FULL_WIDTH)
public class ConsoleHome {
    @Menu @Label("Processes") Processes processes;
    @Menu @Label("Installations") InstallationsPage installations;
}
