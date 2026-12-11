package io.kestra.plugin.googleworkspace.sheets;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import com.google.api.services.sheets.v4.Sheets;
import com.google.api.services.sheets.v4.model.Spreadsheet;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

// A service account has no Drive storage, so the Sheets API refuses to create a spreadsheet for the CI account: the call is mocked
@KestraTest
class CreateSpreadsheetTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldCreateTheSpreadsheetWithTheRenderedTitle() throws Exception {
        var sheets = Mockito.mock(Sheets.class);
        var spreadsheets = Mockito.mock(Sheets.Spreadsheets.class);
        var create = Mockito.mock(Sheets.Spreadsheets.Create.class);
        var request = ArgumentCaptor.forClass(Spreadsheet.class);

        Mockito.when(sheets.spreadsheets()).thenReturn(spreadsheets);
        Mockito.when(spreadsheets.create(request.capture())).thenReturn(create);
        Mockito.when(create.execute()).thenReturn(
            new Spreadsheet()
                .setSpreadsheetId("spreadsheet-id")
                .setSpreadsheetUrl("https://docs.google.com/spreadsheets/d/spreadsheet-id/edit")
        );

        var task = Mockito.spy(
            CreateSpreadsheet.builder()
                .id(CreateSpreadsheetTest.class.getSimpleName())
                .type(CreateSpreadsheet.class.getName())
                .title(Property.ofExpression("Report {{ inputs.name }}"))
                .build()
        );
        Mockito.doReturn(sheets).when(task).connection(Mockito.any());

        var output = task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of("name", "Q4")));

        assertThat(request.getValue().getProperties().getTitle(), is("Report Q4"));
        assertThat(output.getSpreadsheetId(), is("spreadsheet-id"));
        assertThat(output.getSpreadsheetUrl(), is("https://docs.google.com/spreadsheets/d/spreadsheet-id/edit"));
    }
}
