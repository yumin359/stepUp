package com.example.backend.batch.employee.processor;

import com.example.backend.batch.employee.dto.EmployeeCsvDto;
import com.example.backend.batch.employee.entity.Employee;
import com.example.backend.batch.employee.repository.EmployeeRepository;
import com.example.backend.batch.employee.service.EmployeeNumberGenerator;
import com.example.backend.batch.student.dto.StudentCsvDto;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.stream.Collectors;

@Component
@RequiredArgsConstructor
@Slf4j
public class EmployeeItemProcessor implements ItemProcessor<List<EmployeeCsvDto>, List<Employee>> {

    private final EmployeeNumberGenerator employeeNumberGenerator;
    private final EmployeeRepository employeeRepository;

    @Override
    public List<Employee> process(List<EmployeeCsvDto> csvDataList) throws Exception {
        log.info("Processing {} CSV records", csvDataList.size());

        // 데이터 유효성 검사
        validateCsvData(csvDataList);

        // 중복 체크 및 필터링 (CSV 단계에서)
        List<EmployeeCsvDto> nonDuplicateCsvData = csvDataList.stream()
                .filter(dto -> {
                    boolean isDuplicate = employeeRepository.existsByNameAndBirthDateAndGender(
                            dto.getName(),
                            dto.getBirthDateAsLocalDate(),
                            dto.getGender()
                    );
                    if (isDuplicate) {
                        log.info("Duplicate employee found, skipping: {} ({})",
                                dto.getName(), dto.getBirthDateAsLocalDate());
                    }
                    return !isDuplicate;
                })
                .collect(Collectors.toList());

        log.info("After duplicate check: {} employees remaining", nonDuplicateCsvData.size());

        // 사번 생성 및 Employee 엔티티 변환
        List<Employee> employees = employeeNumberGenerator.generateEmployeeNumbers(nonDuplicateCsvData);

        log.info("Generated {} employee records with employee numbers", employees.size());

        // 생성된 사번 로그 (샘플)
        employees.stream()
                .limit(5)
                .forEach(employee -> log.info("Generated employee: {} - {}",
                        employee.getEmployeeNo(), employee.getName()));

        return employees;
    }

    /**
     * CSV 데이터 유효성 검사
     */
    private void validateCsvData(List<EmployeeCsvDto> csvDataList) {
        for (int i = 0; i < csvDataList.size(); i++) {
            EmployeeCsvDto dto = csvDataList.get(i);
            int lineNumber = i + 1; // CSV 파일의 실제 라인 번호 (헤더 고려)

            if (dto.getName() == null || dto.getName().trim().isEmpty()) {
                throw new IllegalArgumentException("Line " + lineNumber + ": 이름이 비어있습니다.");
            }

            if (dto.getGender() == null || (!dto.getGender().equals("남") && !dto.getGender().equals("여"))) {
                throw new IllegalArgumentException("Line " + lineNumber + ": 성별은 '남' 또는 '여'만 가능합니다.");
            }

            if (dto.getBirthDate() == null || dto.getBirthDate().trim().isEmpty()) {
                throw new IllegalArgumentException("Line " + lineNumber + ": 생년월일이 비어있습니다.");
            }

            if (dto.getJobFunction() == null || dto.getJobFunction().trim().isEmpty()) {
                throw new IllegalArgumentException("Line " + lineNumber + ": 부서가 비어있습니다.");
            }

            if (dto.getHireDate() == null || dto.getHireDate().trim().isEmpty()) {
                throw new IllegalArgumentException("Line " + lineNumber + ": 입사일이 비어있습니다.");
            }

            try {
                dto.getBirthDateAsLocalDate();
            } catch (Exception e) {
                throw new IllegalArgumentException("Line " + lineNumber + ": 생년월일 형식이 올바르지 않습니다. (YYYY-MM-DD)");
            }

            try {
                dto.getHireDateAsLocalDate();
            } catch (Exception e) {
                throw new IllegalArgumentException("Line " + lineNumber + ": 입사일 형식이 올바르지 않습니다.");
            }
        }
    }
}
